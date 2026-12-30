# Documentation Update Log

## 2026-12-30
* **Fix**: A cancellation buffered before the `worker_report` prompt returned finalized the assignment as `delivery_failed` without the promised coordinator alert (the inbox handler queued behind the report saw no status transition). Both finalize paths now raise the same deduped `report_delivery_cancelled` alert after the receipt is persisted; README and architecture document both orderings and the single-buffered-event limit.

## 2026-12-28
* **Creation**: Initialized opencode-worker-reporting workspace from archive repo commit 70b111a (34 tests, 228 expects, isolated load PASS); documented assignment registry, tools, receipts, watchdog and verification.
