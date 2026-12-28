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
| Plugin tools | `worker_report` (caller/target from registry, idempotency, allowlist) and `worker_report_status` | `src/index.ts` |
| Watchdog | Grace nudges, max-nudge escalation, run-failure/interruption alerts, deadline sweep, reload reconciliation, stream reconnect | `src/index.ts` |
| Shared registry | `worker-session` registers assignments and reassignments; one open assignment per worker | `~/lab/bin/worker-session` |

# Boundaries

- Report text is sent to the registered coordinator but not stored in state/logs (only hash/length/receipt metadata).
- Shadow mode (`shadow: true`) suppresses autonomous nudges/alerts while explicit `worker_report` still sends; live lab uses active mode with graceMs 30000/maxNudges 1.
- State writes use atomic replace; Python helper/plugin interprocess locking remains a known limitation.
- No secrets in state/logs; errors sanitized/truncated.
