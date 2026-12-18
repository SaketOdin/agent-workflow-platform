# ADR 0001: A manual Messages-API tool-use loop

**Status:** Accepted

## Context
The agent must (a) stop before approval-required tools, persist, and resume possibly
hours later on a different worker; (b) checkpoint after every step so a crash loses at
most one step; (c) attach an idempotency key to every tool call; (d) enforce budgets
between steps. We use Claude (`claude-opus-5-5`) through the official `anthropic` SDK.

## Options
1. **SDK tool runner** (`client.beta.messages.tool_runner` + `@beta_tool`). The SDK
   drives the loop and calls our functions as soon as the model requests them.
2. **Anthropic Managed Agents.** Anthropic hosts the loop and a per-session sandbox;
   tools can be gated with permission policies (`always_ask`), sessions stream events.
3. **Manual loop** over `messages.create`: we own every transition.

## Decision
Option 3, written as a resumable state machine (`app/agent.py`): the next action is a
pure function of the persisted run (last message + `last_stop_reason`).

## Consequences
* (+) Approval is a *state* (`awaiting_approval`), not a blocked coroutine: a paused
  run holds no worker, survives deploys, and resumes anywhere.
* (+) Per-step checkpoints, idempotency keys, budgets and traces are natural to add.
* (+) No beta dependency in the core loop.
* (−) We own correctness of the protocol details the runner would handle: append the
  full `response.content` unchanged (thinking blocks included), return all parallel
  `tool_result`s in one user message, `is_error` for failures, handle `max_tokens`
  truncation, `refusal`, `pause_turn`. Each is covered by a test.
* **When Managed Agents would be the better choice:** a team that wants an agent with a
  sandboxed bash/file workspace, doesn't want to operate queues/workers/state, and is
  fine with the hosted session being the system of record (beta; check ZDR/data
  residency needs). Its permission policies and event stream cover the approval UX.
  The tool runner is the right choice for short-lived, in-request agents with no
  approval gates.
