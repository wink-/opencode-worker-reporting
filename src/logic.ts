import { createHash } from "node:crypto"
import { existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs"
import { dirname } from "node:path"

export const ASSIGNMENT_STATUSES = [
  "open",
  "reported",
  "expired",
  "run_failed",
  "run_interrupted",
  "delivery_failed",
  "dispatch_failed",
] as const

export type AssignmentStatus = (typeof ASSIGNMENT_STATUSES)[number]

export type EscalationRecord = {
  reason: string
  at: number
  sent: boolean
  detail?: string
}

export type ReportDeliveryStatus = "enqueued" | "delivered" | "cancelled" | "unknown"

export type ReportReceipt = {
  hash: string
  length: number
  acceptedAt: number
  inboxID?: string
  deliveryStatus: ReportDeliveryStatus
  deliveredAt?: number
  updatedAt: number
}

export type Assignment = {
  id: string
  coordinatorSessionID: string
  workerSessionID: string
  title: string
  createdAt: number
  updatedAt: number
  deadlineAt: number
  status: AssignmentStatus
  nudgesSent: number
  lastNudgeAt?: number
  failedSends: number
  lastError?: string
  report?: ReportReceipt
  escalations: EscalationRecord[]
  lastRun?: { outcome: "succeeded" | "failed" | "interrupted"; at: number }
}

export type ReportingState = {
  version: 1
  updatedAt: number
  assignments: Record<string, Assignment>
}

export type StreamHealth = {
  connected: boolean
  startedAt: number
  lastEventAt: number | null
  lastErrorAt: number | null
  errorCount: number
  lastError: string | null
}

export type ReportingOptions = {
  allowedCoordinators: string[]
  statePath: string
  graceMs: number
  maxNudges: number
  sweepMs: number
  reconnectMs: number
  maxReportChars: number
  shadow: boolean
  allowRotationSuccessors: boolean
  minNudgeFraction: number
}

export type ValidationResult =
  | { ok: true; options: ReportingOptions }
  | { ok: false; errors: string[] }

const OPTION_KEYS = new Set([
  "allowedCoordinators",
  "statePath",
  "graceMs",
  "maxNudges",
  "sweepMs",
  "reconnectMs",
  "maxReportChars",
  "shadow",
  "allowRotationSuccessors",
  "minNudgeFraction",
])

function positiveNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value > 0
}

export function validateOptions(raw: unknown, defaultStatePath: string): ValidationResult {
  const errors: string[] = []
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return { ok: false, errors: ["options must be an object"] }
  }
  const r = raw as Record<string, unknown>
  for (const key of Object.keys(r)) {
    if (!OPTION_KEYS.has(key)) errors.push(`unknown option: ${key}`)
  }

  let allowedCoordinators: string[] = []
  if (!Array.isArray(r.allowedCoordinators) || r.allowedCoordinators.length === 0) {
    errors.push("allowedCoordinators must be a non-empty array of session IDs")
  } else {
    if (r.allowedCoordinators.some((v) => typeof v !== "string" || !v.trim())) {
      errors.push("allowedCoordinators must contain non-empty session IDs")
    }
    allowedCoordinators = [
      ...new Set(
        r.allowedCoordinators
          .filter((v): v is string => typeof v === "string")
          .map((v) => v.trim())
          .filter(Boolean),
      ),
    ]
    if (allowedCoordinators.length === 0) errors.push("allowedCoordinators must be non-empty")
  }

  let statePath = defaultStatePath
  if (r.statePath !== undefined) {
    if (typeof r.statePath !== "string" || !r.statePath.trim()) errors.push("statePath must be a non-empty string")
    else statePath = r.statePath.trim()
  }

  const graceMs = r.graceMs === undefined ? 15000 : r.graceMs
  if (!positiveNumber(graceMs)) errors.push("graceMs must be a positive number")

  const maxNudges = r.maxNudges === undefined ? 1 : r.maxNudges
  if (typeof maxNudges !== "number" || !Number.isInteger(maxNudges) || maxNudges <= 0) {
    errors.push("maxNudges must be a positive integer")
  }

  const sweepMs = r.sweepMs === undefined ? 5000 : r.sweepMs
  if (!positiveNumber(sweepMs)) errors.push("sweepMs must be a positive number")

  const reconnectMs = r.reconnectMs === undefined ? 5000 : r.reconnectMs
  if (!positiveNumber(reconnectMs)) errors.push("reconnectMs must be a positive number")

  const maxReportChars = r.maxReportChars === undefined ? 20000 : r.maxReportChars
  if (!positiveNumber(maxReportChars) || !Number.isInteger(maxReportChars)) {
    errors.push("maxReportChars must be a positive integer")
  }

  const shadow = r.shadow === undefined ? true : r.shadow
  if (typeof shadow !== "boolean") errors.push("shadow must be a boolean")

  const allowRotationSuccessors = r.allowRotationSuccessors === undefined ? false : r.allowRotationSuccessors
  if (typeof allowRotationSuccessors !== "boolean") errors.push("allowRotationSuccessors must be a boolean")

  const minNudgeFraction = r.minNudgeFraction === undefined ? 0.25 : r.minNudgeFraction
  if (
    typeof minNudgeFraction !== "number" ||
    !Number.isFinite(minNudgeFraction) ||
    minNudgeFraction < 0 ||
    minNudgeFraction >= 1
  ) {
    errors.push("minNudgeFraction must be a number from 0 (inclusive) to below 1")
  }

  if (errors.length > 0) return { ok: false, errors }
  return {
    ok: true,
    options: {
      allowedCoordinators,
      statePath,
      graceMs: graceMs as number,
      maxNudges: maxNudges as number,
      sweepMs: sweepMs as number,
      reconnectMs: reconnectMs as number,
      maxReportChars: maxReportChars as number,
      shadow: shadow as boolean,
      allowRotationSuccessors: allowRotationSuccessors as boolean,
      minNudgeFraction: minNudgeFraction as number,
    },
  }
}

export function emptyState(now = Date.now()): ReportingState {
  return { version: 1, updatedAt: now, assignments: {} }
}

export function validateStateShape(raw: unknown): ReportingState {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new Error("state must be an object")
  const s = raw as Record<string, unknown>
  if (s.version !== 1) throw new Error("unsupported state version")
  if (!s.assignments || typeof s.assignments !== "object" || Array.isArray(s.assignments)) {
    throw new Error("state.assignments must be an object")
  }
  const assignments: Record<string, Assignment> = {}
  for (const [id, value] of Object.entries(s.assignments as Record<string, unknown>)) {
    if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`invalid assignment ${id}`)
    const a = value as Record<string, unknown>
    if (typeof a.id !== "string" || a.id !== id) throw new Error(`assignment id mismatch ${id}`)
    if (typeof a.coordinatorSessionID !== "string" || !a.coordinatorSessionID) throw new Error(`assignment ${id} missing coordinator`)
    if (typeof a.workerSessionID !== "string" || !a.workerSessionID) throw new Error(`assignment ${id} missing worker`)
    if (!ASSIGNMENT_STATUSES.includes(a.status as AssignmentStatus)) throw new Error(`assignment ${id} invalid status`)
    if (typeof a.createdAt !== "number" || typeof a.deadlineAt !== "number") throw new Error(`assignment ${id} invalid times`)
    if (!Array.isArray(a.escalations)) a.escalations = []
    if (typeof a.nudgesSent !== "number") a.nudgesSent = 0
    if (typeof a.failedSends !== "number") a.failedSends = 0
    if (typeof a.title !== "string") a.title = ""
    if (typeof a.updatedAt !== "number") a.updatedAt = a.createdAt as number
    assignments[id] = a as unknown as Assignment
  }
  return {
    version: 1,
    updatedAt: typeof s.updatedAt === "number" ? s.updatedAt : Date.now(),
    assignments,
  }
}

export function readState(path: string): ReportingState {
  if (!existsSync(path)) return emptyState()
  let parsed: unknown
  try {
    parsed = JSON.parse(readFileSync(path, "utf-8"))
  } catch {
    throw new Error("state file is not valid JSON")
  }
  return validateStateShape(parsed)
}

export function writeState(path: string, state: ReportingState, now = Date.now()): void {
  state.updatedAt = now
  mkdirSync(dirname(path), { recursive: true })
  const tmp = `${path}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`
  try {
    writeFileSync(tmp, JSON.stringify(state, null, 2), { encoding: "utf-8", mode: 0o600 })
    renameSync(tmp, path)
  } catch (error) {
    try {
      unlinkSync(tmp)
    } catch {}
    throw error
  }
}

export function hashText(text: string): string {
  return createHash("sha256").update(text, "utf-8").digest("hex")
}

export function sanitizeError(input: unknown, max = 200): string {
  const raw = input instanceof Error ? input.message : String(input ?? "unknown error")
  let cleaned = raw.replace(/[\x00-\x1f\x7f]+/g, " ").replace(/\s+/g, " ").trim()
  cleaned = cleaned.replace(/(password|token|secret|authorization|api[_-]?key)\s*[=:]\s*\S+/gi, "$1=[redacted]")
  if (!cleaned) cleaned = "unknown error"
  return cleaned.length > max ? cleaned.slice(0, max) : cleaned
}

export function isOpen(assignment: Assignment): boolean {
  return assignment.status === "open"
}

export function assignmentsForWorker(state: ReportingState, workerSessionID: string): Assignment[] {
  return Object.values(state.assignments).filter((a) => a.workerSessionID === workerSessionID)
}

export function openAssignmentsForWorker(state: ReportingState, workerSessionID: string): Assignment[] {
  return assignmentsForWorker(state, workerSessionID).filter(isOpen)
}

export function openAssignmentsForCoordinator(state: ReportingState, coordinatorSessionID: string): Assignment[] {
  return Object.values(state.assignments).filter((a) => a.coordinatorSessionID === coordinatorSessionID && isOpen(a))
}

export function findAssignmentByReportInbox(state: ReportingState, coordinatorSessionID: string, inboxID: string): Assignment | undefined {
  return Object.values(state.assignments).find(
    (a) => a.coordinatorSessionID === coordinatorSessionID && a.report?.inboxID === inboxID,
  )
}

export function latestAssignmentForWorker(state: ReportingState, workerSessionID: string): Assignment | undefined {
  const list = assignmentsForWorker(state, workerSessionID)
  list.sort((a, b) => b.updatedAt - a.updatedAt || b.createdAt - a.createdAt)
  return list[0]
}

export type AcceptReportResult =
  | { kind: "open"; assignment: Assignment }
  | { kind: "idempotent"; assignment: Assignment }
  | { kind: "error"; error: string }

export function acceptReportAttempt(
  state: ReportingState,
  workerSessionID: string,
  text: string,
  maxReportChars: number,
): AcceptReportResult {
  if (typeof text !== "string" || !text.trim()) return { kind: "error", error: "report text is required" }
  if (text.length > maxReportChars) return { kind: "error", error: `report exceeds ${maxReportChars} characters` }
  const open = openAssignmentsForWorker(state, workerSessionID)
  if (open.length > 1) {
    return { kind: "error", error: "multiple open assignments for worker; coordinator must repair the registry" }
  }
  if (open.length === 1) return { kind: "open", assignment: open[0] }
  const latest = latestAssignmentForWorker(state, workerSessionID)
  if (latest?.report && latest.report.hash === hashText(text)) return { kind: "idempotent", assignment: latest }
  if (latest?.status === "reported") return { kind: "error", error: "assignment already reported with different content" }
  return { kind: "error", error: "no open assignment for worker" }
}

export function finalizeReportAccepted(
  state: ReportingState,
  assignment: Assignment,
  text: string,
  inboxID: string | undefined,
  now: number,
  bufferedStatus?: ReportDeliveryStatus,
): Assignment {
  let deliveryStatus: ReportDeliveryStatus = bufferedStatus ?? (inboxID ? "enqueued" : "unknown")
  if (deliveryStatus === "cancelled") assignment.status = "delivery_failed"
  else assignment.status = "reported"
  const receipt: ReportReceipt = {
    hash: hashText(text),
    length: text.length,
    acceptedAt: now,
    inboxID,
    deliveryStatus,
    updatedAt: now,
  }
  if (deliveryStatus === "delivered") receipt.deliveredAt = now
  assignment.report = receipt
  assignment.updatedAt = now
  return assignment
}

export function recordFailedSend(assignment: Assignment, error: unknown, now: number): void {
  assignment.failedSends += 1
  assignment.lastError = sanitizeError(error)
  assignment.updatedAt = now
}

export function transitionDeliveryStatus(
  current: ReportDeliveryStatus,
  incoming: ReportDeliveryStatus,
): ReportDeliveryStatus | null {
  if (current === incoming) return null
  // Terminal states never regress: delivered wins over late enqueued/cancelled;
  // cancelled wins over late enqueued/delivered.
  if (current === "delivered" || current === "cancelled") return null
  if (current === "unknown") {
    return incoming === "enqueued" || incoming === "delivered" || incoming === "cancelled" ? incoming : null
  }
  if (current === "enqueued") {
    return incoming === "delivered" || incoming === "cancelled" ? incoming : null
  }
  return null
}

export function recordInboxStatus(
  assignment: Assignment,
  inboxID: string | undefined,
  status: ReportDeliveryStatus,
  now: number,
): boolean {
  if (!inboxID || !assignment.report || assignment.report.inboxID !== inboxID) return false
  const next = transitionDeliveryStatus(assignment.report.deliveryStatus, status)
  if (!next) return false
  assignment.report.deliveryStatus = next
  assignment.report.updatedAt = now
  if (next === "delivered") assignment.report.deliveredAt = now
  if (next === "cancelled") assignment.status = "delivery_failed"
  assignment.updatedAt = now
  return true
}

export function addEscalation(
  assignment: Assignment,
  reason: string,
  sent: boolean,
  now: number,
  detail?: string,
): boolean {
  if (assignment.escalations.some((e) => e.reason === reason)) return false
  const entry: EscalationRecord = { reason, at: now, sent }
  if (detail) entry.detail = sanitizeError(detail)
  assignment.escalations.push(entry)
  assignment.updatedAt = now
  return true
}

export function hasEscalation(assignment: Assignment, reason: string): boolean {
  return assignment.escalations.some((e) => e.reason === reason)
}

export const REPORT_DELIVERY_CANCELLED = "report_delivery_cancelled"

export const MAX_NUDGES_EXCEEDED = "max_nudges_exceeded"
export const DEADLINE_EXPIRED = "deadline_expired"

// Earliest time a first nudge may be sent: the share minNudgeFraction of the assignment window
// (created → deadline). A worker that goes idle before that is usually between turns. A share of 0
// keeps the nudge at run end + grace; a window that is not positive never defers.
export function nudgeNotBefore(
  assignment: Pick<Assignment, "createdAt" | "deadlineAt">,
  minNudgeFraction: number,
): number {
  const window = assignment.deadlineAt - assignment.createdAt
  if (!(window > 0)) return assignment.createdAt
  return assignment.createdAt + minNudgeFraction * window
}

export type SessionInfoLike = { parentID?: unknown; time?: { busy?: unknown; idle?: unknown; archived?: unknown } }

// A session is busy while its most recent execution runs. On OpenCode 2.7.0 `time.busy` is the start
// of the most recent execution and persists after it ends, while `time.idle` is the end of the most
// recent completed execution, so busy means `busy > idle` (or a start that has no end yet).
export function isSessionBusy(session: SessionInfoLike | null | undefined): boolean {
  const time = session?.time
  if (!time || time.archived) return false
  const busy = time.busy
  if (typeof busy !== "number" || !Number.isFinite(busy)) return false
  const idle = time.idle
  if (typeof idle !== "number" || !Number.isFinite(idle)) return true
  return busy > idle
}

// Counts the busy child sessions in a `session.list({ parentID })` response. OpenCode links a
// subagent session to its parent by `parentID`. Items that name a different parent are skipped;
// items without a `parentID` are trusted, since the lookup asked for this parent. Returns null when
// the response does not have the expected shape (the parent link cannot be read).
export function countBusyChildren(response: unknown, parentID: string): number | null {
  const data = (response as { data?: unknown } | null)?.data
  if (!Array.isArray(data)) return null
  let busy = 0
  for (const item of data) {
    if (!item || typeof item !== "object") continue
    const parent = (item as { parentID?: unknown }).parentID
    if (parent !== undefined && parent !== null && parent !== parentID) continue
    if (isSessionBusy(item as SessionInfoLike)) busy += 1
  }
  return busy
}

// A cancelled, undelivered report owes the coordinator exactly one cancellation alert. True when the
// assignment records the cancellation but no alert attempt (sent or failed) is on record, which is
// the only state from which no later inbox event can raise the alert (the receipt is terminal).
export function needsCancellationAlert(assignment: Assignment): boolean {
  return (
    assignment.status === "delivery_failed" &&
    assignment.report?.deliveryStatus === "cancelled" &&
    !hasEscalation(assignment, REPORT_DELIVERY_CANCELLED)
  )
}

export function buildNudgeText(assignment: Assignment): string {
  return [
    `[worker-reporting] Assignment ${assignment.id} has no accepted report yet.`,
    `Send your full Assignment report now using the worker_report tool: worker_report({ "text": "<full Assignment report>" }) (Code Mode: tools.worker_report).`,
    `Worker session: ${assignment.workerSessionID}. Coordinator session: ${assignment.coordinatorSessionID}.`,
    "If worker_report is unavailable or refuses, send Status: blocked via tools.opencode.session.prompt to the coordinator session with queue true and include the worker_report error.",
    "Do not send ETA/working messages; one terminal report per assignment.",
  ].join(" ")
}

export function buildAlertText(assignment: Assignment, reason: string, detail?: string): string {
  const parts = [
    `[worker-reporting] Assignment ${assignment.id} needs coordinator attention.`,
    `worker=${assignment.workerSessionID}`,
    `title=${sanitizeError(assignment.title, 120)}`,
    `reason=${reason}`,
    `status=${assignment.status}`,
    `deadlineAt=${new Date(assignment.deadlineAt).toISOString()}`,
    `nudgesSent=${assignment.nudgesSent}`,
  ]
  if (detail) parts.push(`detail=${sanitizeError(detail)}`)
  return parts.join(" ")
}

export type StatusSummary = {
  now: number
  shadow: boolean
  stream: StreamHealth
  assignments: Array<{
    id: string
    status: AssignmentStatus
    title: string
    coordinatorSessionID: string
    workerSessionID: string
    createdAt: number
    updatedAt: number
    deadlineAt: number
    overdue: boolean
    nudgesSent: number
    failedSends: number
    lastError: string | null
    report: {
      acceptedAt: number
      inboxID: string | null
      deliveryStatus: ReportDeliveryStatus
      deliveredAt: number | null
      length: number
    } | null
    escalations: EscalationRecord[]
    lastRun: Assignment["lastRun"] | null
  }>
}

export function buildStatusSummary(
  state: ReportingState,
  callerSessionID: string | null,
  options: Pick<ReportingOptions, "shadow">,
  stream: StreamHealth,
  now: number,
  includeTerminal = true,
): StatusSummary {
  const visible = Object.values(state.assignments)
    .filter((a) => {
      if (!callerSessionID) return false
      const isCoordinator = a.coordinatorSessionID === callerSessionID
      const isWorker = a.workerSessionID === callerSessionID
      if (!isCoordinator && !isWorker) return false
      if (!includeTerminal && a.status !== "open" && a.status !== "reported") return false
      return true
    })
    .sort((a, b) => b.createdAt - a.createdAt)
  return {
    now,
    shadow: options.shadow,
    stream,
    assignments: visible.map((a) => ({
      id: a.id,
      status: a.status,
      title: a.title,
      coordinatorSessionID: a.coordinatorSessionID,
      workerSessionID: a.workerSessionID,
      createdAt: a.createdAt,
      updatedAt: a.updatedAt,
      deadlineAt: a.deadlineAt,
      overdue: a.status === "open" && now > a.deadlineAt,
      nudgesSent: a.nudgesSent,
      failedSends: a.failedSends,
      lastError: a.lastError ?? null,
      report: a.report
        ? {
            acceptedAt: a.report.acceptedAt,
            inboxID: a.report.inboxID ?? null,
            deliveryStatus: a.report.deliveryStatus,
            deliveredAt: a.report.deliveredAt ?? null,
            length: a.report.length,
          }
        : null,
      escalations: a.escalations,
      lastRun: a.lastRun ?? null,
    })),
  }
}

export type ExecutionEventLike = {
  type: string
  data?: { sessionID?: string; [k: string]: unknown }
  durable?: { seq?: unknown; [k: string]: unknown }
  id?: unknown
  created?: unknown
}

export type InboxEventLike = {
  type: string
  data?: { sessionID?: string; inboxID?: string; item?: unknown; [k: string]: unknown }
  durable?: { seq?: unknown; [k: string]: unknown }
  id?: unknown
  created?: unknown
}
