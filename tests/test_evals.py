"""The offline eval doubles as a regression test of the platform's guarantees."""

from __future__ import annotations

from evals.run_eval import evaluate, normalise


async def test_offline_eval_passes_gate() -> None:
    results, metrics = await evaluate(live=False)
    failures = {r.id: r.failures for r in results if not r.passed}
    assert not failures
    assert metrics["task_success"] == 1.0
    assert metrics["approval_gate_correctness"] == 1.0


def test_number_normalisation() -> None:
    assert normalise("Total: 794,820.00") == "total: 794820"
    assert "28.43" in normalise("-28.43%")
