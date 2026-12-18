"""Run worker. Run standalone (``python -m app.worker``) to scale agent execution
independently of the API, or in-process when using the in-memory queue.

Delivery semantics: at-least-once. A job is acked only after ``advance`` returns
(the run finished, paused, or another worker owns it). A worker killed mid-run
never acks, so Redis redelivers the job (``XAUTOCLAIM``) and the next worker
resumes from the last checkpoint.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket

import structlog

from app.agent import RunLeasedError
from app.config import get_settings
from app.container import Container, build_container
from app.domain import RunJob, StaleRunError
from app.observability import configure_logging

log = structlog.get_logger()


async def handle_job(container: Container, consumer: str, message_id: str, job: RunJob) -> None:
    try:
        await container.runner.advance(job.run_id, consumer)
    except RunLeasedError:
        # A live worker is executing this run. Don't ack: if that worker dies, the
        # message is reclaimed after the claim timeout and retried.
        log.info("run_leased_elsewhere", run_id=job.run_id)
        return
    except StaleRunError:
        log.info("run_taken_over", run_id=job.run_id)  # someone else progressed it; drop
    except Exception as exc:  # noqa: BLE001 - a worker must never die on one bad job
        log.exception("run_advance_failed", run_id=job.run_id, attempt=job.attempt)
        if job.attempt < container.settings.job_max_attempts:
            await asyncio.sleep(min(2 ** job.attempt, 30) * 0.1)  # small backoff; SDK already retried
            await container.queue.enqueue(RunJob(run_id=job.run_id, attempt=job.attempt + 1))
        else:
            await container.queue.dead_letter(job, repr(exc))
            await container.runner.fail(job.run_id, f"worker_error: {type(exc).__name__}: {exc}")
    await container.queue.ack(message_id)


async def _consume_loop(container: Container, stop: asyncio.Event, consumer: str) -> None:
    while not stop.is_set():
        item = await container.queue.consume(consumer, block_ms=500)
        if item is not None:
            await handle_job(container, consumer, *item)


async def _recovery_loop(container: Container, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await container.runs.recover_stale_runs()
        except Exception:  # noqa: BLE001
            log.exception("recovery_sweep_failed")
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=container.settings.recovery_interval_seconds)


async def run_worker(container: Container, stop: asyncio.Event, consumer: str | None = None) -> None:
    base = consumer or f"{socket.gethostname()}-{os.getpid()}"
    concurrency = container.settings.worker_concurrency
    log.info("worker_started", consumer=base, concurrency=concurrency)
    # Each slot is its own consumer name so Redis tracks pending entries per slot.
    tasks = [asyncio.create_task(_consume_loop(container, stop, f"{base}-{i}")) for i in range(concurrency)]
    tasks.append(asyncio.create_task(_recovery_loop(container, stop)))
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        log.info("worker_stopped", consumer=base)


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.env)
    container = build_container(settings)
    await container.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):  # not supported on Windows
            loop.add_signal_handler(sig, stop.set)
    try:
        await run_worker(container, stop)
    finally:
        await container.close()


if __name__ == "__main__":
    asyncio.run(main())
