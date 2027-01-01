---
type: System
title: "opencode-worker-reporting architecture"
description: "Assignment registry, worker_report tools, delivery receipts, shadow/active watchdog and state boundaries."
tags: [architecture, opencode, plugin, reporting]
status: draft
---

# Overview

`opencode-worker-reporting` is an OpenCode V2 server plugin (`opencode.worker-reporting`) that pairs with `~/lab/bin/worker-session` through a shared JSON state file (`~/.local/state/opencode/worker-reporting/state.json`). Assignments are registered before dispatch; workers report with the `worker_report` tool; delivery receipts come from inbox events; an event-driven watchdog nudges/escalates missing reports.

# Components

| Component | Responsibility | Location |
| --- | --- | --- |
| State store | Atomic 0600 JSON writes, validation, assignment/report/receipt helpers | `src/logic.ts` |
| Plugin tools | `worker_report` (caller/target from registry, idempotency, allowlist, rotation lineage) and `worker_report_status` | `src/index.ts` |
| Watchdog | Grace nudges, max-nudge escalation, run-failure/interruption alerts, deadline sweep, reload reconciliation, stream reconnect | `src/index.ts` |
| Shared registry | `worker-session` registers assignments and reassignments; one open assignment per worker | `~/lab/bin/worker-session` |

# Delivery receipts and cancellation alerts

Receipt status is monotonic (`unknown → enqueued → delivered`, `enqueued → cancelled`) and
`delivered`/`cancelled` are terminal. Inbox events are consumed one at a time from the event stream
while `worker_report` holds the plugin's state lock for the duration of its coordinator prompt, so an
event published during that prompt is buffered (`recentInboxStatus`) and applied when the receipt is
finalized; at most one event is buffered per report, later events take the post-receipt path.

A cancellation of an undelivered report flips the assignment to `delivery_failed` and must produce
exactly one `report_delivery_cancelled` coordinator alert in either ordering:

- **post-receipt**: the inbox handler records the transition `enqueued → cancelled`, persists, then
  alerts (the handler only alerts on a transition, and the alert is deduped per reason);
- **buffered**: `finalizeReportAccepted` already applies `cancelled`, so the inbox handler queued
  behind the report finds no transition and returns; the finalize paths (first acceptance and the
  persistence-recovery retry) therefore raise the same alert themselves, after the receipt is
  persisted, through the same deduped `sendCoordinatorAlertLocked` path.

Both paths share reason, text, metadata, shadow-mode logging and the coordinator allowlist; a
failing alert is recorded as an unsent escalation and never fails the report.

Because the receipt is terminal once cancelled, no later inbox event can re-trigger the alert, so
the deadline sweep also reconciles any `delivery_failed` assignment with a `cancelled` receipt and
no `report_delivery_cancelled` attempt on record (`needsCancellationAlert`): receipt persisted
before the plugin stopped, alert state write failed, or state written by a version without the
buffered path. The reconciliation runs once per assignment per process; an attempt on record
(sent or failed) is never repeated. Alerts attempted in this process are kept in memory with their
record: a later attempt for the same reason never resends, but restores the record when its state
write had failed, so dedupe stays exact across a restart.

# Coordinator allowlist and rotation successors

`allowedCoordinators` is the security allowlist of coordinator session IDs; every send path (new
reports, idempotent re-sends, nudges, autonomous alerts, sweep reconciliation) consults it
asynchronously and records a deduped `coordinator_not_allowed` escalation when it refuses. A
coordinator rotation replaces session IDs, so with `allowRotationSuccessors` enabled the check also
accepts a rotation successor of an allowed coordinator: the session-rotation wizard stamps
`metadata["opencode.session-handoff"]` with `rotatedFrom` on the successor and `rotatedTo` on the
predecessor. Lineage is accepted only when the pair is bidirectional, the predecessor is archived
(`time.archived`), and the predecessor is itself allowed (allowlisted or recursively, at most five
hops up; a sixth hop is refused). Every failed lookup, thrown error, missing/malformed field,
cycle, or depth overflow fails closed; without a `session.get` API in the plugin context, lineage
never applies and only the allowlist does.

# Nudge timing

The grace handler (`handleGrace`, run at run end + `graceMs` and after every nudge or deferral)
nudges only a worker that is idle with no running children, and escalates only at the deadline:

- **Deadline share.** `nudgeNotBefore` is `createdAt + minNudgeFraction × (deadlineAt − createdAt)`
  (default share 0.25). A grace check before that moment logs `nudge_deferred reason=deadline_share`
  and reschedules itself for the mark; share 0 never defers.
- **Subagent children.** OpenCode links a subagent session to its parent with `parentID`. The
  handler calls `ctx.session.list({ parentID: worker })` read-only and counts the busy children
  (`isSessionBusy`: `time.busy > time.idle`, or a `busy` start without an `idle` end; archived
  sessions never count). A busy child defers the nudge (`nudge_deferred reason=busy_children`) and
  the check repeats every `graceMs` until the children are idle, the worker reports, or the sweep
  expires the assignment. Without `session.list`, on a failed lookup, or on an unexpected response
  shape the handler logs `child_sessions_unreadable` with the reason and falls back to the plain
  grace timing.
- **Escalation at the deadline.** With the nudge budget spent and the report missing, the handler
  reschedules for `deadlineAt` instead of alerting; `expireOverdue` (shared with the sweep) then
  expires the assignment and raises one alert: `max_nudges_exceeded` when the budget was spent,
  `deadline_expired` otherwise. The alert dedupes by reason, so the grace path and the sweep
  reaching the deadline produce one alert, not two.

Shadow mode runs the same chain in memory (`shadowProgress`): `shadow_would_nudge` once the gates
pass, `shadow_would_escalate` at the deadline, and the sweep's `shadow_would_alert` uses the same
reason rule.

# Boundaries

- Report text is sent to the registered coordinator but not stored in state/logs (only hash/length/receipt metadata).
- Shadow mode (`shadow: true`) suppresses autonomous nudges/alerts while explicit `worker_report` still sends; live lab uses active mode with graceMs 30000/maxNudges 1.
- State writes use atomic replace; Python helper/plugin interprocess locking remains a known limitation.
- No secrets in state/logs; errors sanitized/truncated.
