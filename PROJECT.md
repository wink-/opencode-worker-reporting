---
type: Project
title: "opencode-worker-reporting"
description: "OpenCode V2 server plugin: assignment registry, worker_report tool, durable receipts, shadow/active watchdog and status"
tags: [project, opencode, plugin, reporting, orchestration]
x-lab-owner: "Oracle"
x-lab-stage: evaluated
x-lab-target: "opencode-plugin"
x-lab-victory: "76 Bun tests/485 expects pass, build and isolated OpenCode 2.7.0 load active; worker_report routes registered assignments, receipts track inbox enqueued/delivered/cancelled monotonically with exactly one cancellation alert in either ordering (buffered or post-receipt) and sweep reconciliation of missed alerts, rotation-successor lineage is accepted only for bidirectional archived rotations and fails closed otherwise, a nudge considers only an idle worker with no busy subagent children after the deadline share has elapsed and escalates only at the deadline, shadow/active watchdog and status behave, and eval/evaluate.sh passes"
x-lab-created: "2026-12-28T02:15:00Z"
x-lab-updated: "2027-01-01T22:46:00Z"
---

# opencode-worker-reporting

OpenCode V2 server plugin: shared worker assignment registry, `worker_report` and `worker_report_status` tools, delivery receipts, and a shadow/active watchdog.

## Purpose

Make persistent worker reporting reliable: register (coordinator, worker, title, deadline) before dispatch, let workers report through a tool that derives caller and target, track delivery receipts from inbox events (a cancellation of an undelivered report alerts the coordinator exactly once in either ordering, and the sweep reconciles a missed alert), and nudge/escalate missing reports with dedupe and safe persistence.

## Scope

- `index.ts`, `src/logic.ts`, `src/index.ts` — plugin state store, validation, tools (including optional rotation-successor lineage behind `allowRotationSuccessors`), watchdog, stream loop.
- `src/logic.test.ts`, `src/index.test.ts` — 76 tests with mocked server contexts (including a `session.list` of subagent children) and temp state.
- `scripts/isolated-load.sh` — disposable OpenCode server load check.
- Shared JSON state schema matching `~/lab/bin/worker-session`.

## Victory criteria

- `bun test` 76 pass / 485 expects; `bun build` success.
- Isolated OpenCode 2.6.7 server lists `opencode.worker-reporting` active.
- Live shadow/active reporting verified: worker_report receipt delivered, active nudge recovers a silent worker.
- Nudge timing: a delegating worker (idle between turns while subagent children run) is not nudged; the first nudge waits for the deadline share; no escalation before the deadline.
- `lab eval opencode-worker-reporting` PASS.

## Non-goals

- Does not wake failed/interrupted workers; coordinator owns recovery.
- Does not store raw report text; only hash/length/receipt metadata.
- No public release/tag yet.

## Evaluation plan

- Objective: `scripts/test.sh` (bun test) + `scripts/isolated-load.sh` + OKF docs validation.
- Judgment: `eval/criteria.md`.
- Promotion target and deploy owner: `opencode-plugin` (manual/package install).

## Stage history

- 2026-12-28: Created workspace from hardened archive plugin commit 70b111a; live local active (`shadow:false`, `graceMs:30000`); evaluated.
- 2026-12-30: Fixed the buffered-cancellation alert gap (a cancellation buffered before the receipt exists now alerts exactly once at finalization) and added sweep reconciliation of missed cancellation alerts plus restoration of alert records lost to failed state writes; re-evaluated (49 tests / 343 expects).
- 2026-12-31: Added `allowRotationSuccessors` (default `false`): rotation successors of allowed coordinators are accepted only for bidirectional, archived rotation pairs (max five hops, fail closed); allowlist check made asynchronous across all send paths; gates re-run on the feature branch in a scratch clone (64 tests / 413 expects, build, isolated load, docs validation) — branch awaits review/promotion; version 0.2.0.
- 2027-01-01: Stopped nudging a worker whose subagents are still running (the plugin read the idle between the worker's own turns as a finished run and escalated minutes into a long deadline): a nudge now waits for `minNudgeFraction` (default 0.25) of the assignment window and for the worker's subagent children (linked by `parentID`, busy while `time.busy > time.idle`) to be idle, falling back to the old timing with a log line when the link is unreadable; `max_nudges_exceeded` is raised only once the deadline has passed (76 tests / 485 expects); version 0.2.1.
