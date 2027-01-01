# Documentation Update Log

## 2027-01-01
* **Fix**: A worker that delegates its reading to fresh subagents is idle between its own turns while
  its child sessions run; the watchdog read that idle as a finished run without a report and
  nudged, then escalated `max_nudges_exceeded`, minutes into a long deadline. A nudge now considers
  only a worker that is idle with no running children: at each grace check the plugin lists the
  worker's child sessions read-only through the SDK (`session.list({ parentID })`, the link OpenCode
  puts on a subagent session) and treats the worker as still working while any child is busy
  (`time.busy > time.idle`; on 2.7.0 `busy` persists after a run). When the parent link cannot be
  read it falls back to the previous timing and logs `child_sessions_unreadable`. Deferred nudges
  are logged as `nudge_deferred` with the reason and repeated every `graceMs`.
* **Feature**: New option `minNudgeFraction` (default `0.25`): no nudge before that share of the
  assignment window (registered → deadline) has elapsed, since an early idle is usually a worker
  between turns; `0` keeps the nudge at run end + grace. `max_nudges_exceeded` is now raised only
  once the deadline has passed: at the deadline the assignment expires with exactly one alert —
  `max_nudges_exceeded` when the nudge budget was spent and the report is still missing,
  `deadline_expired` otherwise. `graceMs`, `maxNudges`, `sweepMs` and the other options keep their
  defaults; an in-progress report still counts as reported. README documents the behaviour and the
  option, architecture documents the gates; version 0.2.1 (76 tests / 485 expects).

## 2026-12-31
* **Feature**: Added `allowRotationSuccessors` (default `false`). When enabled, a rotation successor
  of an allowed coordinator is accepted as allowed so a coordinator rotation no longer kills the
  reporting channel: the session-rotation wizard's `opencode.session-handoff` metadata must be
  bidirectional (`rotatedFrom` on the successor, matching `rotatedTo` on the predecessor), the
  predecessor must be archived, and the predecessor must itself be allowed, at most five hops up.
  The allowlist check is now asynchronous and applied on every path; all lookups and malformed
  values fail closed. README documents the option and trust reasoning; architecture documents the
  lineage check.

## 2026-12-30
* **Fix**: A cancellation buffered before the `worker_report` prompt returned finalized the assignment as `delivery_failed` without the promised coordinator alert (the inbox handler queued behind the report saw no status transition). Both finalize paths now raise the same deduped `report_delivery_cancelled` alert after the receipt is persisted; README and architecture document both orderings and the single-buffered-event limit.
* **Hardening**: The deadline sweep reconciles `delivery_failed` assignments whose cancellation alert was never recorded (covers state written before the fix, a stop between receipt and alert, and failed alert state writes), once per process and never retrying an attempt on record. An alert whose escalation record failed to persist is no longer left record-less: the next same-reason attempt restores the record from memory without resending, keeping dedupe exact across restarts.

## 2026-12-28
* **Creation**: Initialized opencode-worker-reporting workspace from archive repo commit 70b111a (34 tests, 228 expects, isolated load PASS); documented assignment registry, tools, receipts, watchdog and verification.
