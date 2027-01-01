# opencode-worker-reporting

OpenCode V2 server plugin + shared assignment registry for persistent worker reporting.

Replaces the earlier `worker-watch` prototype (which was never activated live) with an
assignment/receipt design:

- `~/lab/bin/worker-session` registers an assignment `(coordinator session ID, worker session ID,
  title, deadline)` in a shared JSON state file **before** dispatching a prompt. One open
  assignment per worker is enforced; `worker-session assign` registers reassignments for an existing
  persistent worker session.
- The plugin exposes a `worker_report` tool. The tool derives the caller session ID from the tool
  runtime context and the coordinator from the registry — workers do not pass a target. The report is
  sent to the coordinator with `delivery: "queue"` and `metadata.workerReport` (assignment ID, worker
  session ID, text hash), and a receipt is recorded. Identical retries are idempotent; different
  content after a completed report is refused; unknown/expired assignments are refused.
- Delivery receipts are tracked separately from acceptance and **monotonic**:
  `unknown → enqueued → delivered` and `enqueued → cancelled`; `delivered` and `cancelled` are
  terminal, so out-of-order/late `enqueued` or `cancelled` events cannot downgrade a delivered
  report. A cancellation of an undelivered report flips it to `delivery_failed` with exactly one
  `report_delivery_cancelled` coordinator alert, whether the cancellation is observed after the
  receipt exists or arrives first (buffered, see below); a cancellation after delivery is ignored.
  Receipts are buffered so an event arriving before the tool call returns still matches and
  carries `deliveredAt`. A buffered cancellation raises the same alert when the receipt is
  finalized (the inbox handler that follows sees no status transition), so both orderings alert
  exactly once, an identical retry never re-alerts, and shadow mode only logs it. The event stream
  is consumed one event at a time, so at most one inbox event is buffered per report. Duplicate
  inbox events are deduped when seq/id/created is present.
- Watchdog (event stream + sweep):
  - on `session.execution.succeeded` for an open assignment: schedule grace; at grace send at most
    `maxNudges` nudges to the worker (telling it to use `worker_report`), then one deduped coordinator
    alert (`max_nudges_exceeded`) — but only once the deadline has passed (see "Nudge timing");
    failed nudge records `failedSends`/`lastError` and sends one `nudge_failed` alert;
  - on `session.execution.failed` / `interrupted`: no auto-wake; assignment becomes
    `run_failed` / `run_interrupted` and one coordinator alert is recorded;
  - deadline sweep expires overdue `open` assignments once and sends one coordinator alert
    (`deadline_expired`, or `max_nudges_exceeded` when the worker had already spent its nudge budget);
    it also reconciles `delivery_failed` assignments whose cancellation alert was never recorded
    (receipt persisted before the plugin stopped, alert state write failed, or an earlier version)
    with the same deduped `report_delivery_cancelled` alert — once per process, never retried
    once an attempt (sent or failed) is on record;
  - reload reconciliation: startup sweep loads persisted state and expires overdue assignments;
  - event stream failure is recorded in health (`connected`, `lastEventAt`, `lastErrorAt`,
    `errorCount`, sanitized `lastError`) and reconnects after `reconnectMs`.
- **Hardening from adversarial review:** `allowedCoordinators` is enforced on new sends, idempotent
  receipt lookups, and all autonomous alerts/nudges; multiple open assignments never select an
  arbitrary assignment for nudging (logged plus one deduped coordinator repair alert); grace timers
  are cleared on terminal transitions; execution/inbox dedupe keys avoid collapsing events without
  seq/id; a post-send state-write failure returns `persisted:false`, keeps an in-memory receipt so an
  identical retry does not resend, and retries persistence; nudge/alert sends use safe persistence;
  a cancellation buffered before the receipt exists alerts the coordinator exactly once at
  finalization (on the recovery retry too), and a failing alert never fails the report;
  an alert whose escalation record failed to persist is never resent — the next attempt for the
  same reason restores the record from memory.
- **Rotation successors:** a coordinator rotation replaces session IDs, which would otherwise kill
  the reporting channel until a human edits `allowedCoordinators`. With `allowRotationSuccessors`
  enabled, a successor session of an allowed coordinator is accepted as allowed when the rotation
  wizard's stamping is intact on both sides (see below). The check is asynchronous and applied on
  every path that consults the allowlist (new reports, idempotent re-sends, nudges, and all
  autonomous alerts/sweeps), and any failed lookup, malformed value, cycle, or depth overflow fails
  closed to not-allowed.
- **Shadow mode is the default** (`shadow: true`): `worker_report` still sends explicitly and records
  receipts, but autonomous nudges/alerts are only logged (`shadow_would_*`), never sent. Set
  `shadow: false` only after a live shadow pilot and explicit approval.
- `worker_report_status` tool returns sanitized assignment/receipt/overdue/stream-health/failed-send
  data for the calling coordinator or worker (no report text; only hash length/hash-derived receipt
  metadata).

## Options

| Option | Type | Default | Meaning |
|---|---|---|---|
| `allowedCoordinators` | `string[]` | required | Non-empty allowlist of coordinator session IDs accepted from assignments. |
| `statePath` | `string` | `~/.local/state/opencode/worker-reporting/state.json` | Shared JSON state file (same path `worker-session` uses via `WORKER_REPORT_STATE`). |
| `graceMs` | `number` | `15000` | Wait after worker run end before nudging; also wait after nudge before escalation. |
| `maxNudges` | `number` | `1` | Maximum nudges per open assignment before coordinator escalation. |
| `minNudgeFraction` | `number` | `0.25` | Share of the assignment window (registered → deadline) that must elapse before the first nudge; `0` keeps the nudge at run end + grace (see "Nudge timing"). |
| `sweepMs` | `number` | `5000` | Deadline sweep interval. |
| `reconnectMs` | `number` | `5000` | Event-stream reconnect delay after stream end/error. |
| `maxReportChars` | `number` | `20000` | Reject reports larger than this. |
| `shadow` | `boolean` | `true` | Suppress autonomous nudges/alerts (logs only); explicit `worker_report` still sends. |
| `allowRotationSuccessors` | `boolean` | `false` | Accept a rotation successor of an allowed coordinator as allowed (see "Rotation successors"). |

Invalid/missing options, unavailable plugin APIs, or a malformed existing state file make setup fail
closed. Unknown options are rejected. `minNudgeFraction` must be a number from `0` (inclusive) to
below `1`.

### Nudge timing

A nudge considers only a worker that is **idle with no running children**, and never early in the
assignment:

1. **A share of the deadline first.** No nudge before `minNudgeFraction` (default 25 %) of the
   assignment window — `createdAt` → `deadlineAt` — has elapsed, even when the worker is idle with
   no children: a worker that goes idle early is usually between turns. The grace check is rescheduled
   for that moment. `minNudgeFraction: 0` keeps the nudge at run end + `graceMs`.
2. **No running children.** OpenCode links a subagent session to its parent by the session's
   `parentID`. At each grace check the plugin asks the server, read-only through the SDK
   (`ctx.session.list({ parentID: <worker> })`), for the worker's child sessions and treats the worker
   as still working while any of them is busy: on OpenCode 2.7.0 `time.busy` is the start of the most
   recent execution and persists after it ends, while `time.idle` is the end of the most recent
   completed execution, so a child is busy while `busy > idle` (or has a start and no end). The check
   is repeated every `graceMs` until the children are idle, the worker reports, or the deadline sweep
   expires the assignment. When the parent link cannot be read — no `session.list` in the plugin
   context, a failed lookup, or an unexpected response — the plugin falls back to the plain grace
   timing and logs `child_sessions_unreadable` with the reason. A deferred nudge is logged as
   `nudge_deferred` (`reason=deadline_share` or `reason=busy_children`).
3. **No escalation before the deadline.** Once `maxNudges` nudges are spent, `max_nudges_exceeded` is
   raised only after `deadlineAt` has passed. At the deadline the assignment expires (`expired`) with
   exactly one coordinator alert: `max_nudges_exceeded` when the worker had spent its nudge budget and
   still has not reported, `deadline_expired` otherwise (deduped by reason, whether the grace path or
   the sweep reaches the deadline first).

A worker that reports at any point closes the assignment as before: the grace timer is cleared and
no nudge or escalation follows. Shadow mode simulates the same chain (`shadow_would_nudge`, then
`shadow_would_escalate` at the deadline) without sending anything.

### Rotation successors

The session rotation wizard stamps both sides of a rotation in session metadata:
the successor session gets `metadata["opencode.session-handoff"].rotatedFrom` (its predecessor's
session ID) and the archived predecessor gets `rotatedTo` (its successor's session ID). When
`allowRotationSuccessors` is on, a coordinator that is not itself allowlisted is still accepted when
**all** of the following hold, walking predecessors up to five hops (a sixth hop is refused):

- the coordinator session exists and carries a non-empty `rotatedFrom` that differs from its own ID;
- that predecessor exists and carries `rotatedTo` equal to the coordinator's ID — the pair must be
  **bidirectional**, so a hand-forged one-sided claim is refused;
- the predecessor is archived (`time.archived` is set) — a stale or never-completed rotation is
  refused;
- the predecessor is itself allowed: in `allowedCoordinators`, or recursively an accepted successor.

The trust reasoning: accepting a successor solely on its own `rotatedFrom` claim would let any
session self-assert lineage. Requiring the predecessor to carry the matching `rotatedTo` and to be
archived means both sessions must have been stamped by the same rotation, and only completed
rotations count. Every failed lookup, thrown error, missing/malformed field, cycle, or depth
overflow fails closed to not allowed; when the plugin context has no `session.get` API, lineage
never applies and only the allowlist does. The refusal reason code stays `coordinator_not_allowed`,
and the `worker_report` refusal text appends a hint to enable the option while it is off.

## State file

JSON, version 1, `assignments` keyed by assignment ID (`wa_<ms>_<random>`). Shared with
`~/lab/bin/worker-session` (Python stdlib); both sides write atomically via temp file + rename.
Reports themselves are **not** stored; only a SHA-256 hash, length, timestamps, inbox ID and delivery
status are persisted. Errors are sanitized/truncated and common secret patterns redacted.

## Tests and verification

```bash
bun test                              # 76 unit/integration tests
bun build src/index.ts --target=bun --no-bundle --outfile=/tmp/opencode/worker-reporting-build.js
bash scripts/isolated-load.sh         # temp OpenCode server; checks /api/plugin active
```

Unit tests use mocked plugin contexts/event streams and temporary state files, covering:
validation/state errors, worker_report acceptance/idempotency/refusal/delivery failure, receipt
events and cancellation alerts (post-receipt and buffered before the receipt exists, including
shadow mode, a failing alert, the persistence-recovery retry, the coordinator allowlist and
watchdog interplay), rotation-successor lineage (end-to-end routing, chains, depth limit, and
fail-closed refusals), cancellation-alert reconciliation in the sweep and restoration of an alert
record lost to a failed state write, grace/nudge/escalation/no-loop, report-before/after-grace
suppression, duplicate end events, failed/interrupted no auto-wake, two-worker isolation, deadline
sweep, shadow mode, reload reconciliation, status filtering/overdue/failed sends, and stream failure
reconnect/health. Nudge timing: a worker whose subagent child is busy is not nudged and is nudged
once the child is idle, the default deadline share defers the first nudge, `minNudgeFraction: 0`
keeps the old timing, no escalation before the deadline and one after it, the deadline sweep's
reason once nudges were spent, a report closing a deferred assignment, and the logged fallback when
the parent link is unreadable (no `session.list`, or a failing one).

## Limits

- Single state file; concurrency is serialized inside the plugin with atomic writes, but external
  writers (`worker-session`) are not locked against simultaneous plugin writes (registration happens
  before dispatch; state is small). Treat the file as lab-local durable state, not a database.
- Report attribution is exact for registered assignments (via `worker_report`), avoiding the old
  "any coordinator message clears everyone" flaw. Legacy direct `session.prompt` reports are not
  accepted as receipts; workers are told to use `worker_report` and fall back to a blocked report.
- Stuck runs without an execution end event are covered only by the assignment deadline sweep, not
  by a liveness probe.
- No raw report text is stored in status/logs; the plugin still sends the report text to the
  registered coordinator as the worker's message.
