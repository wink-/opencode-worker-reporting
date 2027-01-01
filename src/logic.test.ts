import { afterEach, describe, expect, test } from "bun:test"
import { mkdtempSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import {
  acceptReportAttempt,
  addEscalation,
  buildAlertText,
  buildNudgeText,
  buildStatusSummary,
  countBusyChildren,
  emptyState,
  finalizeReportAccepted,
  hashText,
  isSessionBusy,
  needsCancellationAlert,
  nudgeNotBefore,
  readState,
  recordFailedSend,
  recordInboxStatus,
  sanitizeError,
  validateOptions,
  writeState,
  REPORT_DELIVERY_CANCELLED,
  type Assignment,
  type ReportingState,
  type StreamHealth,
} from "./logic"

const tempDirs: string[] = []
function tempPath(name = "state.json"): string {
  const dir = mkdtempSync(join(tmpdir(), "worker-reporting-test-"))
  tempDirs.push(dir)
  return join(dir, name)
}

afterEach(() => {
  while (tempDirs.length) {
    const dir = tempDirs.pop()!
    rmSync(dir, { recursive: true, force: true })
  }
})

const baseOptions = {
  allowedCoordinators: ["ses_coord"],
  statePath: "/tmp/state.json",
  graceMs: 100,
  maxNudges: 1,
  sweepMs: 1000,
  reconnectMs: 1000,
  maxReportChars: 500,
  shadow: true,
}

function makeAssignment(overrides: Partial<Assignment> = {}): Assignment {
  const now = 1000
  return {
    id: "wa_1",
    coordinatorSessionID: "ses_coord",
    workerSessionID: "ses_worker",
    title: "Test task",
    createdAt: now,
    updatedAt: now,
    deadlineAt: now + 60000,
    status: "open",
    nudgesSent: 0,
    failedSends: 0,
    escalations: [],
    ...overrides,
  }
}

function stateWith(assignments: Assignment[]): ReportingState {
  const state = emptyState(1000)
  for (const a of assignments) state.assignments[a.id] = a
  return state
}

describe("validateOptions", () => {
  test("accepts minimal valid options and defaults", () => {
    const res = validateOptions({ allowedCoordinators: [" ses_coord ", "ses_coord"] }, "/default/state.json")
    expect(res.ok).toBe(true)
    if (res.ok) {
      expect(res.options.allowedCoordinators).toEqual(["ses_coord"])
      expect(res.options.statePath).toBe("/default/state.json")
      expect(res.options.shadow).toBe(true)
      expect(res.options.graceMs).toBe(15000)
      expect(res.options.maxNudges).toBe(1)
      expect(res.options.sweepMs).toBe(5000)
      expect(res.options.reconnectMs).toBe(5000)
      expect(res.options.maxReportChars).toBe(20000)
    }
  })

  test("fails closed on bad options", () => {
    expect(validateOptions(undefined, "/x").ok).toBe(false)
    expect(validateOptions({}, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: [] }, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: [""] }, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: ["ses_c"], graceMs: 0 }, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: ["ses_c"], maxNudges: 1.5 }, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: ["ses_c"], shadow: "yes" }, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: ["ses_c"], bogus: true }, "/x").ok).toBe(false)
    expect(validateOptions({ allowedCoordinators: ["ses_c"], maxReportChars: 1.2 }, "/x").ok).toBe(false)
  })

  test("allowRotationSuccessors is optional, defaults to false, and is type-checked", () => {
    const on = validateOptions({ allowedCoordinators: ["ses_c"], allowRotationSuccessors: true }, "/x")
    expect(on.ok).toBe(true)
    if (on.ok) expect(on.options.allowRotationSuccessors).toBe(true)
    const off = validateOptions({ allowedCoordinators: ["ses_c"] }, "/x")
    expect(off.ok).toBe(true)
    if (off.ok) expect(off.options.allowRotationSuccessors).toBe(false)
    expect(validateOptions({ allowedCoordinators: ["ses_c"], allowRotationSuccessors: "yes" }, "/x").ok).toBe(false)
  })

  test("minNudgeFraction is optional, defaults to 0.25, and must be a number in [0, 1)", () => {
    const dflt = validateOptions({ allowedCoordinators: ["ses_c"] }, "/x")
    expect(dflt.ok).toBe(true)
    if (dflt.ok) expect(dflt.options.minNudgeFraction).toBe(0.25)
    for (const value of [0, 0.5, 0.99]) {
      const res = validateOptions({ allowedCoordinators: ["ses_c"], minNudgeFraction: value }, "/x")
      expect(res.ok).toBe(true)
      if (res.ok) expect(res.options.minNudgeFraction).toBe(value)
    }
    for (const value of [-0.01, 1, 1.5, "0.25", NaN, Infinity, null]) {
      expect(validateOptions({ allowedCoordinators: ["ses_c"], minNudgeFraction: value }, "/x").ok).toBe(false)
    }
  })
})

describe("nudge timing helpers", () => {
  test("nudgeNotBefore is the share of the created-to-deadline window; 0 never defers", () => {
    const assignment = { createdAt: 1000, deadlineAt: 5000 }
    expect(nudgeNotBefore(assignment, 0.25)).toBe(2000)
    expect(nudgeNotBefore(assignment, 0.5)).toBe(3000)
    expect(nudgeNotBefore(assignment, 0)).toBe(1000)
    // A window that is not positive never defers.
    expect(nudgeNotBefore({ createdAt: 5000, deadlineAt: 5000 }, 0.25)).toBe(5000)
    expect(nudgeNotBefore({ createdAt: 6000, deadlineAt: 5000 }, 0.25)).toBe(6000)
  })

  test("a session is busy while its latest execution runs: busy > idle, or a start without an end", () => {
    expect(isSessionBusy({ time: { busy: 2000, idle: 1000 } })).toBe(true)
    expect(isSessionBusy({ time: { busy: 2000 } })).toBe(true)
    expect(isSessionBusy({ time: { busy: 1000, idle: 2000 } })).toBe(false) // busy persists after the run
    expect(isSessionBusy({ time: { busy: 2000, idle: 2000 } })).toBe(false)
    expect(isSessionBusy({ time: { idle: 2000 } })).toBe(false)
    expect(isSessionBusy({ time: {} })).toBe(false)
    expect(isSessionBusy({ time: { busy: "2000", idle: 1000 } })).toBe(false)
    expect(isSessionBusy({ time: { busy: 2000, idle: 1000, archived: 3000 } })).toBe(false)
    expect(isSessionBusy({})).toBe(false)
    expect(isSessionBusy(undefined)).toBe(false)
  })

  test("countBusyChildren counts busy sessions linked to the parent; an unexpected shape is unreadable", () => {
    const list = { data: [
      { id: "c_busy", parentID: "ses_w", time: { busy: 2000, idle: 1000 } },
      { id: "c_idle", parentID: "ses_w", time: { busy: 1000, idle: 2000 } },
      { id: "c_other", parentID: "ses_other", time: { busy: 2000, idle: 1000 } },
      { id: "c_noparent", time: { busy: 2000, idle: 1000 } }, // trusted: the lookup asked for this parent
    ] }
    expect(countBusyChildren(list, "ses_w")).toBe(2)
    expect(countBusyChildren({ data: [] }, "ses_w")).toBe(0)
    expect(countBusyChildren({ data: [{ id: "c", parentID: "ses_w", time: { busy: 1000, idle: 2000 } }] }, "ses_w")).toBe(0)
    expect(countBusyChildren({}, "ses_w")).toBeNull()
    expect(countBusyChildren({ data: "nope" }, "ses_w")).toBeNull()
    expect(countBusyChildren(null, "ses_w")).toBeNull()
  })
})

describe("state store", () => {
  test("missing state is empty; write/read roundtrips atomically", () => {
    const path = tempPath()
    const empty = readState(path)
    expect(empty.version).toBe(1)
    expect(empty.assignments).toEqual({})
    const state = stateWith([makeAssignment()])
    writeState(path, state, 2000)
    const loaded = readState(path)
    expect(loaded.updatedAt).toBe(2000)
    expect(loaded.assignments.wa_1.workerSessionID).toBe("ses_worker")
  })

  test("malformed or invalid state throws", () => {
    const path = tempPath()
    writeFileSync(path, "{not json")
    expect(() => readState(path)).toThrow(/not valid JSON/)
    writeFileSync(path, JSON.stringify({ version: 2, assignments: {} }))
    expect(() => readState(path)).toThrow(/unsupported state version/)
    writeFileSync(path, JSON.stringify({ version: 1, assignments: { wa_1: { id: "wrong" } } }))
    expect(() => readState(path)).toThrow(/id mismatch/)
    writeFileSync(path, JSON.stringify({ version: 1, assignments: { wa_1: { ...makeAssignment(), status: "bogus" } } }))
    expect(() => readState(path)).toThrow(/invalid status/)
  })
})

describe("report acceptance", () => {
  test("accepts open assignment and dedupes same text after report", () => {
    const state = stateWith([makeAssignment()])
    const first = acceptReportAttempt(state, "ses_worker", "Assignment: x\nStatus: finished", 500)
    expect(first.kind).toBe("open")
    if (first.kind === "open") {
      finalizeReportAccepted(state, first.assignment, "Assignment: x\nStatus: finished", "inbox_1", 1500)
      expect(first.assignment.status).toBe("reported")
      expect(first.assignment.report?.deliveryStatus).toBe("enqueued")
      expect(first.assignment.report?.inboxID).toBe("inbox_1")
    }
    const duplicate = acceptReportAttempt(state, "ses_worker", "Assignment: x\nStatus: finished", 500)
    expect(duplicate.kind).toBe("idempotent")
    const different = acceptReportAttempt(state, "ses_worker", "different report", 500)
    expect(different.kind).toBe("error")
    if (different.kind === "error") expect(different.error).toContain("different content")
  })

  test("rejects unknown worker, multiple open, empty and oversized reports", () => {
    const none = acceptReportAttempt(emptyState(), "ses_w", "hello", 500)
    expect(none.kind).toBe("error")
    const state = stateWith([makeAssignment(), makeAssignment({ id: "wa_2", createdAt: 2000 })])
    const multiple = acceptReportAttempt(state, "ses_worker", "hello", 500)
    expect(multiple.kind).toBe("error")
    if (multiple.kind === "error") expect(multiple.error).toContain("multiple open")
    const empty = acceptReportAttempt(stateWith([makeAssignment()]), "ses_worker", "   ", 500)
    expect(empty.kind).toBe("error")
    const tooLong = acceptReportAttempt(stateWith([makeAssignment()]), "ses_worker", "x".repeat(501), 500)
    expect(tooLong.kind).toBe("error")
  })

  test("delivery receipts are monotonic: delivered is terminal, cancel only before delivery", () => {
    const a = makeAssignment()
    const state = stateWith([a])
    finalizeReportAccepted(state, a, "report", "inbox_9", 2000)
    expect(recordInboxStatus(a, "inbox_other", "delivered", 2100)).toBe(false)
    expect(recordInboxStatus(a, "inbox_9", "delivered", 2200)).toBe(true)
    expect(a.report?.deliveryStatus).toBe("delivered")
    expect(a.report?.deliveredAt).toBe(2200)
    // Late/out-of-order enqueued or cancelled events must not downgrade or flip a delivered report.
    expect(recordInboxStatus(a, "inbox_9", "enqueued", 2300)).toBe(false)
    expect(recordInboxStatus(a, "inbox_9", "cancelled", 2400)).toBe(false)
    expect(a.status).toBe("reported")
    expect(a.report?.deliveryStatus).toBe("delivered")

    const b = makeAssignment({ id: "wa_cancel" })
    finalizeReportAccepted(state, b, "report", "inbox_c", 2000)
    expect(recordInboxStatus(b, "inbox_c", "enqueued", 2100)).toBe(false) // already enqueued
    expect(recordInboxStatus(b, "inbox_c", "cancelled", 2200)).toBe(true)
    expect(b.status).toBe("delivery_failed")
    expect(b.report?.deliveryStatus).toBe("cancelled")
    expect(recordInboxStatus(b, "inbox_c", "delivered", 2300)).toBe(false)
  })

  test("buffered cancelled status finalizes as delivery_failed", () => {
    const a = makeAssignment()
    const state = stateWith([a])
    finalizeReportAccepted(state, a, "report", "inbox_b", 2000, "delivered")
    expect(a.status).toBe("reported")
    expect(a.report?.deliveryStatus).toBe("delivered")
    const b = makeAssignment({ id: "wa_b" })
    finalizeReportAccepted(state, b, "report", "inbox_c", 2000, "cancelled")
    expect(b.status).toBe("delivery_failed")
  })
})

describe("escalations and text", () => {
  test("addEscalation dedupes per reason; sanitizeError redacts and truncates", () => {
    const a = makeAssignment()
    expect(addEscalation(a, "deadline_expired", true, 1000)).toBe(true)
    expect(addEscalation(a, "deadline_expired", true, 2000)).toBe(false)
    expect(a.escalations.length).toBe(1)
    expect(sanitizeError(new Error("failed password=abc token: xyz")).includes("abc")).toBe(false)
    expect(sanitizeError("a".repeat(500)).length).toBe(200)
  })

  test("needsCancellationAlert only for a cancelled, undelivered report with no alert attempt on record", () => {
    const cancelled = makeAssignment()
    finalizeReportAccepted(stateWith([cancelled]), cancelled, "report", "inbox_c", 2000, "cancelled")
    expect(needsCancellationAlert(cancelled)).toBe(true)
    // Any attempt on record (sent or failed) satisfies the one-alert promise.
    addEscalation(cancelled, REPORT_DELIVERY_CANCELLED, false, 2100, "inbox closed")
    expect(needsCancellationAlert(cancelled)).toBe(false)
    // A delivered report, an open assignment, and other terminal states never need the alert.
    const delivered = makeAssignment({ id: "wa_d" })
    finalizeReportAccepted(stateWith([delivered]), delivered, "report", "inbox_d", 2000, "delivered")
    expect(needsCancellationAlert(delivered)).toBe(false)
    expect(needsCancellationAlert(makeAssignment())).toBe(false)
    expect(needsCancellationAlert(makeAssignment({ status: "run_failed" }))).toBe(false)
    expect(needsCancellationAlert(makeAssignment({ status: "delivery_failed", report: { ...delivered.report!, inboxID: "inbox_x" } }))).toBe(false)
  })

  test("message builders include assignment/reporting contract and sanitized detail", () => {
    const a = makeAssignment({ title: "Title\nwith newline", nudgesSent: 1 })
    const nudge = buildNudgeText(a)
    expect(nudge).toContain(a.id)
    expect(nudge).toContain("worker_report")
    expect(nudge).toContain("worker_report tool")
    expect(nudge).toContain(a.coordinatorSessionID)
    const alert = buildAlertText(a, "max_nudges_exceeded", "bad\nline")
    expect(alert).toContain("max_nudges_exceeded")
    expect(alert).toContain("detail=bad line")
    expect(alert).not.toContain("\n")
  })

  test("status summary filters by caller, flags overdue/failed, includes receipts but not text", () => {
    const now = 5000
    const a = makeAssignment({ deadlineAt: 4000, failedSends: 2, lastError: "send failed" })
    const b = makeAssignment({ id: "wa_2", workerSessionID: "ses_other", deadlineAt: 9000 })
    const state = stateWith([a, b])
    finalizeReportAccepted(state, b, "secret report text", "inbox_2", 3000)
    const stream: StreamHealth = { connected: true, startedAt: 1, lastEventAt: 2, lastErrorAt: null, errorCount: 0, lastError: null }
    const asCoord = buildStatusSummary(state, "ses_coord", { shadow: false }, stream, now)
    expect(asCoord.assignments.length).toBe(2)
    expect(asCoord.assignments.find((x) => x.id === a.id)?.overdue).toBe(true)
    expect(asCoord.assignments.find((x) => x.id === a.id)?.failedSends).toBe(2)
    const asWorker = buildStatusSummary(state, "ses_worker", { shadow: false }, stream, now)
    expect(asWorker.assignments.map((x) => x.id)).toEqual([a.id])
    expect(JSON.stringify(asCoord)).not.toContain("secret report text")
    const none = buildStatusSummary(state, "ses_unknown", { shadow: true }, stream, now)
    expect(none.assignments).toEqual([])
    expect(none.shadow).toBe(true)
  })
})

describe("hashText", () => {
  test("is stable sha256 hex", () => {
    expect(hashText("hello")).toBe(hashText("hello"))
    expect(hashText("hello")).not.toBe(hashText("Hello"))
    expect(hashText("hello")).toMatch(/^[0-9a-f]{64}$/)
  })
})
