# Documentation Update Log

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
