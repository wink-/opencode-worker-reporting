# Evidence — opencode-worker-reporting

## Repository
- Path: `~/lab/archive/free-worker-reporting/repo`
- Branch: `master` (see `git log -1` for commit hash; this file is committed with the code)
- Predecessor `~/lab/archive/free-worker-watch-plugin-v2/repo` (47 tests, dynamic watchedAgents) is
  **not activated live**; Genius review flagged cross-clear/self-escalation/global-grace and
  delete-before-success blockers. This repo implements the assignment-registry + `worker_report`
  design instead.

## Test results
```
$ bun test
bun test v1.4.5 (a7733435c)

 34 pass
 0 fail
 228 expect() calls
Ran 34 tests across 2 files. [976.00ms]
```
Coverage:
- `src/logic.test.ts` (12 tests): option validation/defaults/fail-closed/unknown keys; atomic state
  write/read; malformed/invalid state rejection; report acceptance, idempotency, different-content
  refusal, unknown/multiple-open/empty/oversized rejection; monotonic delivery receipts
  (delivered terminal, cancelled only before delivery, buffered cancellation); escalation dedupe;
  error sanitization/redaction; nudge/alert text; status summary filtering/overdue/failed sends/no
  report text; hash stability.
- `src/index.test.ts` (22 tests): plugin tools/subscription; fail-closed options and malformed state;
  `worker_report` coordinator routing/metadata/receipt; idempotency and refusals; failed send leaves
  assignment open and retry works; state-write failure after send does not duplicate and retry
  recovers receipt; inbox receipt monotonicity (late cancelled/enqueued after delivered ignored),
  cancelled-before-delivery alert once, early buffered delivery event; allowedCoordinators enforced
  on new/idempotent/autonomous paths; run-end nudge → escalation with no loop; report before grace
  and after nudge suppression; duplicate end events; failed/interrupted no auto-wake + alert;
  two-worker isolation; multiple-open corruption no nudge + one repair alert; deadline sweep
  expiry/late-report refusal/single alert; nudge failure failedSends/alert; shadow mode suppresses
  autonomous sends but simulates nudge→escalate logs and explicit `worker_report` works; reload
  reconciliation of expired vs reported assignments; status tool caller filtering/overdue/failed
  sends; stream failure and normal stream-end health/reconnect.

## Build check
```
$ bun build src/index.ts --target=bun --no-bundle --outfile=/tmp/opencode/worker-reporting-build.js
Transpiled file in 3ms

  worker-reporting-build.js  27.30 KB  (chunk)
```

## Isolated OpenCode server load check
```
$ bash scripts/isolated-load.sh
PASS: isolated OpenCode server lists opencode.worker-reporting active
```
Uses a temp HOME/XDG dirs, free port, plugin options `allowedCoordinators=["ses_coord"]`,
`statePath=<temp>/state.json`, `shadow=true`; asserts `/api/plugin` shows
`opencode.worker-reporting` active. No host config/service touched.

## Integration with worker-session
- `~/lab/bin/worker-session` registers `(coordinatorSessionID, workerSessionID, title, deadlineAt)`
  in the same schema before dispatching a prompt; rejects missing report target and rejects a
  second open assignment for a worker; `assign` registers reassignments for existing persistent
  sessions. Footer tells workers to report with `worker_report({ text })` (Code Mode
  `tools.worker_report`) and gives the exact fallback `session.prompt` call only if the tool is
  unavailable/refuses.
- Helper tests: `python3 -m unittest tests/test_worker_session.py` -> 11 tests pass (including
  spawn registration, dispatch-failure marking, assign reassignment/rejection, required target, and
  lifecycle footer contents).

## Live shadow pilot (2026-12-27)
- Installed live in **shadow mode** (`shadow: true`, allowed coordinator Oracle session, state path
  `~/.local/state/opencode/worker-reporting/state.json`). Live `/api/plugin` active; status stream
  connected.
- Persistent Worker A `ses_d46ba24d6ffe4KFYQsXqURLbRi` was registered by `worker-session spawn`
  (assignment `wa_1798404692781_b7df482f`, 20-minute deadline), worked in archive repos, and
  reported through the `worker_report` tool. Oracle verified the report and underlying repos:
  Blood Census `37ae3ee` (11 tests pass, tracked dist removed, verifier PASS), promotion audit
  `b490e02` (verify-all 5/5 counts, verifier PASS). Registry receipt showed
  `status=reported`, `inboxID=msg_2b94911b5001k3oHX83LcdftcG`, `deliveryStatus=delivered`,
  `nudgesSent=0`, no escalations — the explicit report path works end-to-end in shadow mode.

## Not yet verified / risks
- No live **active-mode** nudges/alerts have been sent; autonomous nudges remain shadow-only
  pending Rob approval. Shadow mode logs simulated `shadow_would_nudge` → `shadow_would_escalate`.
- Plugin unit tests use mock contexts/event streams; isolated load proves plugin loading, live
  Worker A proves explicit report/receipt flow, not provider failure paths.
- State file concurrency between Python helper and plugin relies on atomic replace; no interprocess
  lock. Report text is sent to the coordinator but not stored in state/logs (only hash/length).
- Review findings from adversarial read-only review were fixed in the follow-up commit (monotonic
  receipts, allowedCoordinators on all sends/idempotent lookups, safe persistence/recovery cache,
  multiple-open handling, timer cleanup, shadow escalation simulation, dedupe fallbacks, tests).
- A second read-only verification pass auto-delivered by a free-worker-sub confirmed 34 tests pass and
  spotted one recovery gap: buffered `delivered` status was not merged when recovering an unpersisted
  report. Fixed (buffered status advances the recovery cache and is merged in finalize) with test
  coverage; also removed a duplicate shadow nudge log at run-end so shadow logs one nudge then
  escalation. Build/isolated load rerun PASS (34 tests, 228 expects, 27.30 KB).

## 2026-12-31: rotation successors (`feat/rotation-successor-coordinators`, v0.2.0)

- Added `allowRotationSuccessors` (default `false`): a coordinator rotation successor is accepted as
  allowed only when the rotation wizard's `opencode.session-handoff` stamping is intact —
  `rotatedFrom` on the successor, matching `rotatedTo` on the predecessor (bidirectional), the
  predecessor archived (`time.archived`), and the predecessor itself allowed (allowlisted or
  recursively), at most five hops up. The sixth hop is refused; failed lookups, thrown errors,
  missing/malformed fields, cycles, or a missing `session.get` API all fail closed to
  not-allowed; the escalation reason stays `coordinator_not_allowed` and the refusal text gains an
  enablement hint while the option is off.
- `coordinatorAllowed`/`recordDisallowedCoordinator` are now asynchronous and awaited on every
  call path (new sends, idempotent re-sends, grace/nudge, run-end, deadline sweep, cancellation
  reconciliation, buffered-cancellation alerts).
- Tests extended from 49/343 to 64/413: option validation, end-to-end routing to an accepted
  successor, two-rotation chain, exact five-hop boundary, and refusals for option-off, missing
  successor metadata, malformed `rotatedFrom`, one-sided pair, unarchived predecessor, dead-end
  predecessor, cycle, sixth hop, throwing `session.get`, and no `session.get`, plus a watchdog
  nudge/escalation path to a successor.
- Gates on the feature branch (scratch clone): `bun test` 64 pass/0 fail/413 expects;
  `scripts/test.sh` PASS; `scripts/isolated-load.sh` PASS; `eval/evaluate.sh` PASS (objective
  evaluation, including OKF docs validation); `lab validate docs` 0 errors; `bun build` OK
  (30.88 KB).

## 2027-01-01: nudge timing for delegating workers (`fix/nudge-delegating-workers`, v0.2.1)

- Problem (observed twice in one day): a worker that delegates its reading to fresh subagents is
  idle between its own turns while its child sessions run. With `graceMs` 30 s and `maxNudges` 1 the
  watchdog read that idle as a finished run without a report: it nudged and escalated
  `max_nudges_exceeded` about three minutes into 40- and 60-minute deadlines, the worker spent its
  single `worker_report` on an in-progress line, and the coordinator received a false alert.
- Change: a nudge considers only a worker that is idle with no running children. At each grace check
  the plugin lists the worker's child sessions read-only (`ctx.session.list({ parentID: worker })`;
  OpenCode 2.7.0 links a subagent session to its parent by `parentID`) and treats the worker as still
  working while any child is busy (`time.busy > time.idle`, or a start without an end; `busy`
  persists after a run). Without `session.list`, on a failed lookup, or on an unexpected response it
  logs `child_sessions_unreadable` and keeps the previous timing. New option `minNudgeFraction`
  (default 0.25, range [0, 1)): no nudge before that share of the registered → deadline window has
  elapsed; 0 keeps the nudge at run end + grace. `max_nudges_exceeded` is raised only after the
  deadline has passed; at the deadline the assignment expires with one alert — `max_nudges_exceeded`
  when the nudge budget was spent, `deadline_expired` otherwise (deduped by reason between the grace
  path and the sweep). Other options and defaults are unchanged; an in-progress report still counts
  as reported.
- Parent-link check on the installed OpenCode 2.7.0 (disposable server, HTTP API): a session created
  with `parentID` returns it from `session.get`; `session.list?parentID=<parent>` returns exactly that
  child (none for an unknown parent) with `parentID` and `time` as epoch-ms numbers; `busy`/`idle` are
  absent until a run. The published 2.7.0 SDK types expose `list`/`get` on the plugin session domain
  with `SessionListInput.parentID` and `SessionInfo.time.{busy,idle}`. A live subagent run was not
  exercised here; the first live delegating worker should show `nudge_deferred reason=busy_children`
  rather than `child_sessions_unreadable`.
- Tests 64 → 76 (413 → 485 expects). New tests failed on the unmodified code first (9 index tests
  listed failing plus the logic test file failing to load on the missing exports): busy child defers
  the nudge and the nudge follows once the child is idle; the default share defers the first nudge;
  no escalation before the deadline and exactly one after it; the sweep raises `max_nudges_exceeded`
  once when the budget was spent; `minNudgeFraction: 0` keeps the old timing; a report closes a
  deferred assignment; the unreadable-link fallback (no `session.list`, failing `session.list`);
  option validation and the pure helpers (`nudgeNotBefore`, `isSessionBusy`, `countBusyChildren`).
  Existing watchdog fixtures were registered a minute before now so the default share has elapsed;
  escalation tests use a near deadline. Eight consecutive `bun test` runs: 76 pass / 0 fail.
- Gates on the branch: `scripts/test.sh` 76 pass / 0 fail / 485 expects; `eval/evaluate.sh` PASS
  (objective evaluation, including the isolated OpenCode 2.7.0 load and OKF docs validation);
  `lab validate docs` 0 errors / 0 warnings; `bun build` OK (33.67 KB).
