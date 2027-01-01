import { Plugin } from "@opencode/plugin"
import { homedir } from "node:os"
import { join } from "node:path"
import {
  acceptReportAttempt,
  addEscalation,
  buildAlertText,
  buildNudgeText,
  buildStatusSummary,
  countBusyChildren,
  DEADLINE_EXPIRED,
  finalizeReportAccepted,
  findAssignmentByReportInbox,
  hasEscalation,
  hashText,
  isOpen,
  MAX_NUDGES_EXCEEDED,
  needsCancellationAlert,
  nudgeNotBefore,
  openAssignmentsForWorker,
  readState,
  recordFailedSend,
  recordInboxStatus,
  REPORT_DELIVERY_CANCELLED,
  sanitizeError,
  transitionDeliveryStatus,
  validateOptions,
  writeState,
  type Assignment,
  type EscalationRecord,
  type ExecutionEventLike,
  type InboxEventLike,
  type ReportDeliveryStatus,
  type ReportingOptions,
  type ReportingState,
  type StreamHealth,
} from "./logic"

type SessionPromptInput = {
  sessionID: string
  text: string
  delivery?: "queue" | "steer"
  metadata?: Record<string, unknown>
  id?: string | null
}

type SessionListInput = {
  parentID?: string
  limit?: number
}

type Ctx = {
  options?: unknown
  event?: {
    subscribe(options?: { types?: string[]; signal?: AbortSignal }): AsyncIterable<unknown>
  }
  session?: {
    prompt(input: SessionPromptInput): Promise<unknown>
    get?(input: { sessionID: string }): Promise<unknown>
    list?(input?: SessionListInput): Promise<unknown>
  }
  tool?: {
    transform(callback: (editor: { add(tool: any): void }) => void): Promise<{ dispose?: () => void | Promise<void> }>
  }
}

type Logger = (line: string, fields?: Record<string, unknown>) => void

function makeLogger(): Logger {
  return (line, fields) => {
    const parts = ["[worker-reporting]", line]
    if (fields) {
      for (const [k, v] of Object.entries(fields)) {
        const rendered =
          typeof v === "string"
            ? sanitizeError(v)
            : typeof v === "number" || typeof v === "boolean"
              ? String(v)
              : "redacted"
        parts.push(`${k}=${rendered}`)
      }
    }
    console.error(parts.join(" "))
  }
}

const EXEC_SUCCEEDED = "session.execution.succeeded"
const EXEC_FAILED = "session.execution.failed"
const EXEC_INTERRUPTED = "session.execution.interrupted"
const EXEC_EVENT_TYPES = [EXEC_SUCCEEDED, EXEC_FAILED, EXEC_INTERRUPTED]
const INBOX_EVENT_TYPES = ["session.inbox.enqueued", "session.inbox.delivered", "session.inbox.cancelled"]

function extractInboxID(response: unknown): string | undefined {
  const r = response as any
  if (typeof r?.id === "string" && r.id) return r.id
  if (typeof r?.data?.id === "string" && r.data.id) return r.data.id
  return undefined
}

function eventType(event: unknown): string | null {
  if (!event || typeof event !== "object") return null
  const t = (event as { type?: unknown }).type
  return typeof t === "string" ? t : null
}

function sessionIDFromEvent(event: unknown): string | null {
  const data = (event as { data?: { sessionID?: unknown } } | null)?.data
  return data && typeof data.sessionID === "string" && data.sessionID.trim() ? data.sessionID : null
}

function inboxIDFromEvent(event: unknown): string | null {
  const data = (event as { data?: { inboxID?: unknown } } | null)?.data
  return data && typeof data.inboxID === "string" && data.inboxID ? data.inboxID : null
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms)
    ;(timer as any).unref?.()
  })
}

export default Plugin.define({
  id: "opencode.worker-reporting",
  async setup(ctx) {
    const context = ctx as unknown as Ctx
    const defaultStatePath = join(homedir(), ".local", "state", "opencode", "worker-reporting", "state.json")
    const validation = validateOptions(context.options ?? {}, defaultStatePath)
    if (!validation.ok) {
      throw new Error(`worker-reporting options: ${validation.errors.join("; ")}`)
    }
    const options: ReportingOptions = validation.options
    const log = makeLogger()

    if (!context.event?.subscribe) throw new Error("worker-reporting: ctx.event.subscribe is unavailable")
    if (!context.session?.prompt) throw new Error("worker-reporting: ctx.session.prompt is unavailable")
    if (!context.tool?.transform) throw new Error("worker-reporting: ctx.tool.transform is unavailable")
    if (!options.allowedCoordinators.length) throw new Error("worker-reporting: no allowed coordinators")

    // Fail closed at startup if the shared state file exists but is malformed.
    try {
      readState(options.statePath)
    } catch (error) {
      throw new Error(`worker-reporting: invalid state: ${sanitizeError(error)}`)
    }

    const controller = new AbortController()
    const graceTimers = new Map<string, ReturnType<typeof setTimeout>>()
    const seenEndKeys = new Set<string>()
    const recentInboxStatus = new Map<string, ReportDeliveryStatus>()
    let sweepTimer: ReturnType<typeof setInterval> | undefined
    let toolRegistration: { dispose?: () => void | Promise<void> } | undefined

    const streamHealth: StreamHealth = {
      connected: false,
      startedAt: Date.now(),
      lastEventAt: null,
      lastErrorAt: null,
      errorCount: 0,
      lastError: null,
    }

    const shadowProgress = new Map<string, number>()
    // Alert attempts made in this process, keyed `${assignmentID}:${reason}`. An attempt is never
    // repeated; when its escalation record failed to persist, the record is restored from here.
    const memoryEscalations = new Map<string, EscalationRecord>()
    const reconciledCancellations = new Set<string>()
    const unpersistedReceipts = new Map<
      string,
      { assignmentID: string; inboxID: string | null; deliveryStatus: ReportDeliveryStatus }
    >()
    const seenInboxKeys = new Set<string>()

    let stateQueue: Promise<unknown> = Promise.resolve()
    function serialize<T>(fn: () => T | Promise<T>): Promise<T> {
      const run = stateQueue.then(fn, fn)
      stateQueue = run.then(
        () => undefined,
        () => undefined,
      )
      return run
    }

    function readStateSafe(): ReportingState {
      return readState(options.statePath)
    }

    function persistStateSafe(state: ReportingState, now: number, context: string): boolean {
      for (let attempt = 0; attempt < 2; attempt++) {
        try {
          writeState(options.statePath, state, now)
          return true
        } catch (error) {
          if (attempt === 1) {
            log("state_write_failed", { context, error: sanitizeError(error) })
            return false
          }
        }
      }
      return false
    }

    const HANDOFF_METADATA_KEY = "opencode.session-handoff"
    // Lineage is walked at most this many predecessor hops; the next hop is refused.
    const MAX_ROTATION_DEPTH = 5

    function handoffMetadata(record: unknown): Record<string, unknown> | null {
      const meta = (record as { metadata?: unknown } | null)?.metadata
      if (!meta || typeof meta !== "object" || Array.isArray(meta)) return null
      const handoff = (meta as Record<string, unknown>)[HANDOFF_METADATA_KEY]
      if (!handoff || typeof handoff !== "object" || Array.isArray(handoff)) return null
      return handoff as Record<string, unknown>
    }

    // True only for a rotation successor of an allowed coordinator, as stamped by the session
    // handoff/rotation wizard: the session carries `rotatedFrom`, the predecessor carries the
    // matching `rotatedTo`, the predecessor is archived, and the predecessor is itself allowed
    // (allowlisted or recursively an accepted successor), at most MAX_ROTATION_DEPTH hops up.
    // Every failed lookup, malformed value, cycle or depth overflow fails closed.
    async function isRotationSuccessor(sessionID: string): Promise<boolean> {
      const get = context.session?.get
      if (typeof get !== "function") return false
      const visited = new Set<string>([sessionID])
      let current = sessionID
      for (let hop = 0; hop < MAX_ROTATION_DEPTH; hop++) {
        try {
          const successorRecord = await get({ sessionID: current })
          const rotatedFrom = handoffMetadata(successorRecord)?.rotatedFrom
          if (typeof rotatedFrom !== "string" || !rotatedFrom.trim() || rotatedFrom === current) return false
          const predecessorRecord = await get({ sessionID: rotatedFrom })
          if (!predecessorRecord || typeof predecessorRecord !== "object") return false
          const predecessorHandoff = handoffMetadata(predecessorRecord)
          if (predecessorHandoff?.rotatedTo !== current) return false
          if (!(predecessorRecord as { time?: { archived?: unknown } }).time?.archived) return false
          if (options.allowedCoordinators.includes(rotatedFrom)) return true
          if (visited.has(rotatedFrom)) return false // cycle
          visited.add(rotatedFrom)
          current = rotatedFrom
        } catch {
          return false
        }
      }
      return false
    }

    async function coordinatorAllowed(assignment: Assignment): Promise<boolean> {
      if (options.allowedCoordinators.includes(assignment.coordinatorSessionID)) return true
      if (!options.allowRotationSuccessors) return false
      const allowed = await isRotationSuccessor(assignment.coordinatorSessionID)
      if (allowed) log("coordinator_accepted_via_rotation", { coordinator: assignment.coordinatorSessionID })
      return allowed
    }

    async function recordDisallowedCoordinator(state: ReportingState, assignment: Assignment, now: number, context: string) {
      if (await coordinatorAllowed(assignment)) return false
      log("coordinator_not_allowed", {
        assignment: assignment.id,
        worker: assignment.workerSessionID,
        context,
      })
      if (addEscalation(assignment, "coordinator_not_allowed", false, now, "coordinator not in allowedCoordinators")) {
        assignment.updatedAt = now
        persistStateSafe(state, now, "coordinator_not_allowed")
      }
      return true
    }

    function clearGraceTimer(assignmentID: string) {
      const timer = graceTimers.get(assignmentID)
      if (timer) clearTimeout(timer)
      graceTimers.delete(assignmentID)
    }

    function scheduleGrace(assignmentID: string, delayMs: number) {
      clearGraceTimer(assignmentID)
      const timer = setTimeout(() => {
        graceTimers.delete(assignmentID)
        void handleGrace(assignmentID).catch((error) => log("grace_error", { assignment: assignmentID, error: sanitizeError(error) }))
      }, delayMs)
      ;(timer as any).unref?.()
      graceTimers.set(assignmentID, timer)
    }

    // Longest single wait before the grace handler re-checks a deferred nudge or a pending
    // escalation: a deadline hours or days away is re-checked at most this often, so a timer can
    // never overflow its 32-bit range.
    const MAX_GRACE_DELAY_MS = 60 * 60 * 1000
    function scheduleGraceWithin(assignmentID: string, delayMs: number) {
      scheduleGrace(assignmentID, Math.min(Math.max(delayMs, 0), MAX_GRACE_DELAY_MS))
    }

    // The nudge budget is spent (sent, or simulated in shadow mode) and the report is still missing.
    function nudgeBudgetExhausted(assignment: Assignment): boolean {
      return Math.max(assignment.nudgesSent, shadowProgress.get(assignment.id) ?? 0) >= options.maxNudges
    }

    type NudgeDeferral = {
      reason: "deadline_share" | "busy_children"
      retryMs: number
      busyChildren?: number
    }

    // Why a nudge is not sent yet, or null when the worker may be nudged now: (1) the first nudge
    // waits for minNudgeFraction of the assignment window, since a worker that goes idle early is
    // usually between turns; (2) a worker that delegates to subagents is idle between its own turns
    // while its children run. OpenCode links a child session to its parent by `parentID`, so the
    // worker is still working while any session whose parentID is the worker is busy
    // (`time.busy > time.idle`). When the parent link cannot be read (no session.list, a failed
    // lookup, an unexpected response) this falls back to the plain grace timing and logs why.
    async function nudgeDeferral(assignment: Assignment, now: number): Promise<NudgeDeferral | null> {
      const notBefore = nudgeNotBefore(assignment, options.minNudgeFraction)
      if (now < notBefore) return { reason: "deadline_share", retryMs: notBefore - now }
      const list = context.session?.list
      const unreadable = (reason: string, error?: unknown) =>
        log("child_sessions_unreadable", {
          assignment: assignment.id,
          worker: assignment.workerSessionID,
          reason,
          ...(error === undefined ? {} : { error: sanitizeError(error) }),
        })
      if (typeof list !== "function") {
        unreadable("no_session_list")
        return null
      }
      let busyChildren: number | null
      try {
        busyChildren = countBusyChildren(await list({ parentID: assignment.workerSessionID }), assignment.workerSessionID)
      } catch (error) {
        unreadable("list_failed", error)
        return null
      }
      if (busyChildren === null) {
        unreadable("unexpected_response")
        return null
      }
      if (busyChildren > 0) return { reason: "busy_children", retryMs: options.graceMs, busyChildren }
      return null
    }

    function logNudgeDeferred(assignment: Assignment, deferred: NudgeDeferral): void {
      log("nudge_deferred", {
        assignment: assignment.id,
        worker: assignment.workerSessionID,
        reason: deferred.reason,
        retryMs: Math.round(deferred.retryMs),
        ...(deferred.busyChildren === undefined ? {} : { busyChildren: deferred.busyChildren }),
      })
    }

    // Expires an overdue open assignment with exactly one coordinator alert: the nudge escalation
    // when the worker already spent its nudge budget and still has not reported, the plain deadline
    // expiry otherwise. Shared by the deadline sweep and the grace path (which also reaches the
    // deadline); the alert dedupes by reason, so the assignment alerts once whichever runs first.
    async function expireOverdue(state: ReportingState, assignment: Assignment, now: number): Promise<void> {
      const reason = nudgeBudgetExhausted(assignment) ? MAX_NUDGES_EXCEEDED : DEADLINE_EXPIRED
      assignment.status = "expired"
      assignment.updatedAt = now
      clearGraceTimer(assignment.id)
      shadowProgress.delete(assignment.id)
      log("assignment_expired", { assignment: assignment.id, worker: assignment.workerSessionID })
      if (options.shadow) {
        log("shadow_would_alert", { assignment: assignment.id, worker: assignment.workerSessionID, reason })
      } else if (await recordDisallowedCoordinator(state, assignment, now, "deadline_expired")) {
        // recorded local blocked escalation; no outbound alert
      } else {
        await sendCoordinatorAlertLocked(state, assignment, reason, undefined, now)
      }
    }

    async function sendCoordinatorAlertLocked(
      state: ReportingState,
      assignment: Assignment,
      reason: string,
      detail: string | undefined,
      now: number,
    ): Promise<void> {
      const memoryKey = `${assignment.id}:${reason}`
      if (hasEscalation(assignment, reason)) return
      const remembered = memoryEscalations.get(memoryKey)
      if (remembered) {
        // Already attempted in this process. Never resend; only restore a record whose state write
        // failed, keeping the original attempt time while updatedAt stays monotonic.
        assignment.escalations.push({ ...remembered })
        assignment.updatedAt = now
        persistStateSafe(state, now, `alert:${reason}`)
        log("alert_record_restored", { assignment: assignment.id, reason, sent: remembered.sent })
        return
      }
      if (!(await coordinatorAllowed(assignment))) {
        await recordDisallowedCoordinator(state, assignment, now, "alert")
        return
      }
      if (options.shadow) {
        log("shadow_would_alert", { assignment: assignment.id, worker: assignment.workerSessionID, reason })
        return
      }
      const text = buildAlertText(assignment, reason, detail)
      try {
        await context.session!.prompt({
          sessionID: assignment.coordinatorSessionID,
          text,
          delivery: "queue",
          metadata: { workerReporting: { assignmentID: assignment.id, reason } },
        })
        memoryEscalations.set(memoryKey, { reason, at: now, sent: true })
        addEscalation(assignment, reason, true, now)
        log("alert_sent", { assignment: assignment.id, worker: assignment.workerSessionID, reason })
      } catch (error) {
        const msg = sanitizeError(error)
        memoryEscalations.set(memoryKey, { reason, at: now, sent: false, detail: msg })
        addEscalation(assignment, reason, false, now, msg)
        recordFailedSend(assignment, msg, now)
        log("alert_failed", { assignment: assignment.id, worker: assignment.workerSessionID, reason, error: msg })
      }
      assignment.updatedAt = now
      persistStateSafe(state, now, `alert:${reason}`)
    }

    // A cancellation that reaches the event stream while the report prompt is still in flight is
    // buffered and applied when the receipt is finalized. The inbox handler queued behind that
    // prompt then finds the receipt already `cancelled`, sees no transition and returns without
    // alerting, so the coordinator alert has to be raised here. Same reason, text and dedupe path
    // as the post-receipt path: either ordering yields exactly one `report_delivery_cancelled` alert.
    async function alertIfCancelledAtAcceptance(state: ReportingState, assignment: Assignment, now: number): Promise<void> {
      if (assignment.report?.deliveryStatus !== "cancelled") return
      await sendCoordinatorAlertLocked(state, assignment, REPORT_DELIVERY_CANCELLED, undefined, now)
    }

    async function handleGrace(assignmentID: string): Promise<void> {
      await serialize(async () => {
        const state = readStateSafe()
        const assignment = state.assignments[assignmentID]
        if (!assignment || !isOpen(assignment)) return
        const now = Date.now()
        if (await recordDisallowedCoordinator(state, assignment, now, "nudge")) return
        if (options.shadow) {
          // Simulate the active path: a nudge once the gates pass, escalation only at the deadline.
          const simulated = Math.max(assignment.nudgesSent, shadowProgress.get(assignment.id) ?? 0)
          if (simulated < options.maxNudges) {
            const deferred = await nudgeDeferral(assignment, now)
            if (deferred) {
              logNudgeDeferred(assignment, deferred)
              scheduleGraceWithin(assignment.id, deferred.retryMs)
              return
            }
            log("shadow_would_nudge", {
              assignment: assignment.id,
              worker: assignment.workerSessionID,
              nudgesSent: simulated,
            })
            shadowProgress.set(assignment.id, simulated + 1)
            scheduleGrace(assignment.id, options.graceMs)
          } else if (now >= assignment.deadlineAt) {
            log("shadow_would_escalate", {
              assignment: assignment.id,
              worker: assignment.workerSessionID,
              nudgesSent: simulated,
            })
          } else {
            scheduleGraceWithin(assignment.id, assignment.deadlineAt - now)
          }
          return
        }
        if (assignment.nudgesSent < options.maxNudges) {
          const deferred = await nudgeDeferral(assignment, now)
          if (deferred) {
            logNudgeDeferred(assignment, deferred)
            scheduleGraceWithin(assignment.id, deferred.retryMs)
            return
          }
          try {
            await context.session!.prompt({
              sessionID: assignment.workerSessionID,
              text: buildNudgeText(assignment),
              delivery: "queue",
              metadata: { workerReporting: { assignmentID: assignment.id, kind: "nudge" } },
            })
            assignment.nudgesSent += 1
            assignment.lastNudgeAt = now
            assignment.updatedAt = now
            const persisted = persistStateSafe(state, now, "nudge")
            log("nudge_sent", { assignment: assignment.id, worker: assignment.workerSessionID, nudge: assignment.nudgesSent })
            if (persisted) scheduleGrace(assignment.id, options.graceMs)
          } catch (error) {
            const msg = sanitizeError(error)
            recordFailedSend(assignment, msg, now)
            assignment.updatedAt = now
            persistStateSafe(state, now, "nudge_failed")
            log("nudge_failed", { assignment: assignment.id, worker: assignment.workerSessionID, error: msg })
            await sendCoordinatorAlertLocked(state, assignment, "nudge_failed", msg, now)
          }
        } else if (now < assignment.deadlineAt) {
          // Nudge budget spent: the escalation waits for the deadline, so the coordinator is not
          // alerted minutes into a long assignment. Re-check when the deadline passes.
          scheduleGraceWithin(assignment.id, assignment.deadlineAt - now)
        } else {
          await expireOverdue(state, assignment, now)
          persistStateSafe(state, now, "deadline")
        }
      })
    }

    async function sweep(): Promise<void> {
      await serialize(async () => {
        const state = readStateSafe()
        const now = Date.now()
        let changed = false
        for (const assignment of Object.values(state.assignments)) {
          if (assignment.status !== "open" || assignment.deadlineAt > now) continue
          changed = true
          await expireOverdue(state, assignment, now)
        }
        // A cancellation alert can be missing when the receipt was persisted before the alert and the
        // plugin stopped in between, when the alert's own state write failed, or under a version that
        // dropped buffered cancellations. The receipt is terminal, so no inbox event can re-trigger
        // the alert path: reconcile it here, once per process (the alert itself stays deduped).
        for (const assignment of Object.values(state.assignments)) {
          if (!needsCancellationAlert(assignment) || reconciledCancellations.has(assignment.id)) continue
          reconciledCancellations.add(assignment.id)
          log("cancellation_alert_reconciled", { assignment: assignment.id, worker: assignment.workerSessionID })
          await sendCoordinatorAlertLocked(state, assignment, REPORT_DELIVERY_CANCELLED, undefined, now)
        }
        if (changed) persistStateSafe(state, now, "sweep")
      })
    }

    async function handleInboxEvent(status: ReportDeliveryStatus, event: InboxEventLike): Promise<void> {
      const data = event.data
      const sid = data?.sessionID
      const inboxID = inboxIDFromEvent(event)
      if (!sid || !inboxID) return
      const seq = event.durable?.seq
      const keyParts = typeof seq === "number" || typeof seq === "string" ? String(seq) : event.id ?? event.created
      if (keyParts !== undefined) {
        const dedupeKey = `${event.type}:${sid}:${inboxID}:${String(keyParts)}`
        if (seenInboxKeys.has(dedupeKey)) return
        seenInboxKeys.add(dedupeKey)
        if (seenInboxKeys.size > 2000) {
          const oldest = seenInboxKeys.values().next().value
          if (typeof oldest === "string") seenInboxKeys.delete(oldest)
        }
      }
      const bufferKey = `${sid}:${inboxID}`
      const previousBuffered = recentInboxStatus.get(bufferKey) ?? "unknown"
      const nextBuffered = transitionDeliveryStatus(previousBuffered, status)
      if (nextBuffered) {
        recentInboxStatus.set(bufferKey, nextBuffered)
        for (const entry of unpersistedReceipts.values()) {
          if (entry.inboxID === inboxID) {
            const merged = transitionDeliveryStatus(entry.deliveryStatus, nextBuffered)
            if (merged) entry.deliveryStatus = merged
          }
        }
        if (recentInboxStatus.size > 2000) {
          const oldest = recentInboxStatus.keys().next().value
          if (typeof oldest === "string") recentInboxStatus.delete(oldest)
        }
      }
      await serialize(async () => {
        const state = readStateSafe()
        const assignment = findAssignmentByReportInbox(state, sid, inboxID)
        if (!assignment) return
        const now = Date.now()
        if (!recordInboxStatus(assignment, inboxID, status, now)) return
        if (status === "cancelled" && assignment.status === "delivery_failed") {
          clearGraceTimer(assignment.id)
        }
        persistStateSafe(state, now, `receipt:${status}`)
        log("receipt_updated", { assignment: assignment.id, inbox: inboxID, status })
        if (status === "cancelled" && assignment.status === "delivery_failed") {
          await sendCoordinatorAlertLocked(state, assignment, REPORT_DELIVERY_CANCELLED, undefined, now)
        }
      })
    }

    async function handleExecutionEvent(type: string, event: ExecutionEventLike): Promise<void> {
      const workerSessionID = event.data?.sessionID
      if (typeof workerSessionID !== "string" || !workerSessionID) return
      const seq = event.durable?.seq
      const eventKeyParts =
        typeof seq === "number" || typeof seq === "string" ? String(seq) : (event.id ?? event.created)
      const eventKey =
        eventKeyParts !== undefined ? `${type}:${workerSessionID}:${String(eventKeyParts)}` : null
      if (eventKey) {
        if (seenEndKeys.has(eventKey)) return
        seenEndKeys.add(eventKey)
        if (seenEndKeys.size > 2000) {
          const oldest = seenEndKeys.values().next().value
          if (typeof oldest === "string") seenEndKeys.delete(oldest)
        }
      }

      await serialize(async () => {
        const state = readStateSafe()
        const open = openAssignmentsForWorker(state, workerSessionID)
        if (open.length === 0) return
        const now = Date.now()
        if (open.length > 1) {
          log("multiple_open_assignments", {
            worker: workerSessionID,
            count: open.length,
            assignments: open.map((a) => a.id).join(","),
          })
          await sendCoordinatorAlertLocked(
            state,
            open[0],
            "multiple_open_assignments",
            `open assignments: ${open.map((a) => a.id).join(", ")}`,
            now,
          )
          return
        }
        const assignment = open[0]
        if (await recordDisallowedCoordinator(state, assignment, now, "run_end")) return
        if (type === EXEC_SUCCEEDED) {
          assignment.lastRun = { outcome: "succeeded", at: now }
          assignment.updatedAt = now
          persistStateSafe(state, now, "run_end")
          log("run_end_observed", { assignment: assignment.id, worker: workerSessionID })
          if (options.shadow) {
            // Let the grace path log the single simulated nudge, then simulated escalation.
            scheduleGrace(assignment.id, options.graceMs)
            return
          }
          scheduleGrace(assignment.id, options.graceMs)
        } else {
          const outcome = type === EXEC_FAILED ? "failed" : "interrupted"
          const reason = outcome === "failed" ? "run_failed" : "run_interrupted"
          assignment.lastRun = { outcome, at: now }
          assignment.status = reason
          assignment.updatedAt = now
          clearGraceTimer(assignment.id)
          shadowProgress.delete(assignment.id)
          persistStateSafe(state, now, reason)
          log("run_ended_unreported", { assignment: assignment.id, worker: workerSessionID, reason })
          if (options.shadow) {
            log("shadow_would_alert", { assignment: assignment.id, worker: workerSessionID, reason })
            return
          }
          await sendCoordinatorAlertLocked(state, assignment, reason, undefined, now)
        }
      })
    }

    async function handleEvent(raw: unknown): Promise<void> {
      const type = eventType(raw)
      if (!type) return
      if (type === "session.inbox.enqueued" || type === "session.inbox.delivered" || type === "session.inbox.cancelled") {
        const status: ReportDeliveryStatus = type === "session.inbox.delivered" ? "delivered" : type === "session.inbox.cancelled" ? "cancelled" : "enqueued"
        await handleInboxEvent(status, raw as InboxEventLike)
        return
      }
      if (type === EXEC_SUCCEEDED || type === EXEC_FAILED || type === EXEC_INTERRUPTED) {
        await handleExecutionEvent(type, raw as ExecutionEventLike)
      }
    }

    async function streamLoop(): Promise<void> {
      while (!controller.signal.aborted) {
        try {
          streamHealth.connected = true
          log("stream_connected", {})
          const iterator = context.event!.subscribe({
            types: [...EXEC_EVENT_TYPES, ...INBOX_EVENT_TYPES],
            signal: controller.signal,
          })
          for await (const raw of iterator) {
            streamHealth.connected = true
            streamHealth.lastEventAt = Date.now()
            try {
              await handleEvent(raw)
            } catch (error) {
              log("event_handler_error", { error: sanitizeError(error) })
            }
          }
          if (!controller.signal.aborted) {
            streamHealth.connected = false
            streamHealth.errorCount += 1
            streamHealth.lastErrorAt = Date.now()
            streamHealth.lastError = "stream_ended"
            log("stream_ended", {})
          }
        } catch (error) {
          if (!controller.signal.aborted) {
            streamHealth.connected = false
            streamHealth.errorCount += 1
            streamHealth.lastErrorAt = Date.now()
            streamHealth.lastError = sanitizeError(error)
            log("stream_error", { error: streamHealth.lastError })
          }
        }
        if (!controller.signal.aborted) await delay(options.reconnectMs)
      }
    }

    async function registerTools() {
      const registration = await context.tool!.transform((editor) => {
        editor.add({
          name: "worker_report",
          description:
            "Send the calling persistent worker's final Assignment report to the coordinator registered for its open assignment. Derives caller and target from the registry; no target argument.",
          options: { codemode: true },
          input: {
            type: "object",
            properties: {
              text: { type: "string", description: "Full Assignment report text (Assignment/Status/Question protocol)" },
            },
            required: ["text"],
            additionalProperties: false,
          },
          execute: async (input: any, toolContext: any) => {
            const caller = typeof toolContext?.sessionID === "string" ? toolContext.sessionID : null
            if (!caller) return { content: "worker_report refused: no calling session in tool context" }
            const text = input?.text
            if (typeof text !== "string" || !text.trim()) return { content: "worker_report refused: report text is required" }
            if (text.length > options.maxReportChars) {
              return { content: `worker_report refused: report exceeds ${options.maxReportChars} characters` }
            }
            return await serialize(async () => {
              let state: ReportingState
              try {
                state = readStateSafe()
              } catch (error) {
                log("state_error", { error: sanitizeError(error) })
                return { content: "worker_report refused: state unavailable" }
              }
              const textHash = hashText(text)
              const cacheKey = `${caller}:${textHash}`
              // Recover a receipt whose prompt succeeded but whose state write failed.
              const pending = unpersistedReceipts.get(cacheKey)
              if (pending) {
                const cachedAssignment = state.assignments[pending.assignmentID]
                if (cachedAssignment && isOpen(cachedAssignment)) {
                  const buffered = pending.inboxID
                    ? recentInboxStatus.get(`${cachedAssignment.coordinatorSessionID}:${pending.inboxID}`)
                    : undefined
                  const mergedStatus = buffered
                    ? (transitionDeliveryStatus(pending.deliveryStatus, buffered) ?? pending.deliveryStatus)
                    : pending.deliveryStatus
                  finalizeReportAccepted(
                    state,
                    cachedAssignment,
                    text,
                    pending.inboxID ?? undefined,
                    Date.now(),
                    mergedStatus,
                  )
                  clearGraceTimer(cachedAssignment.id)
                  shadowProgress.delete(cachedAssignment.id)
                  const persisted = persistStateSafe(state, Date.now(), "report_recovery")
                  if (persisted) unpersistedReceipts.delete(cacheKey)
                  await alertIfCancelledAtAcceptance(state, cachedAssignment, Date.now())
                  return {
                    content: JSON.stringify({
                      ok: true,
                      idempotent: true,
                      assignmentID: cachedAssignment.id,
                      inboxID: pending.inboxID,
                      deliveryStatus: cachedAssignment.report?.deliveryStatus ?? "unknown",
                      persisted,
                    }),
                  }
                }
                unpersistedReceipts.delete(cacheKey)
                return {
                  content: JSON.stringify({
                    ok: true,
                    idempotent: true,
                    assignmentID: pending.assignmentID,
                    inboxID: pending.inboxID,
                    deliveryStatus: pending.deliveryStatus,
                    persisted: false,
                  }),
                }
              }
              const attempt = acceptReportAttempt(state, caller, text, options.maxReportChars)
              if (attempt.kind === "error") {
                log("report_refused", { worker: caller, reason: attempt.error })
                return { content: `worker_report refused: ${attempt.error}` }
              }
              if (!(await coordinatorAllowed(attempt.assignment))) {
                log("report_refused", {
                  assignment: attempt.assignment.id,
                  worker: caller,
                  reason: "coordinator_not_allowed",
                })
                const hint = options.allowRotationSuccessors
                  ? ""
                  : " (or set allowRotationSuccessors to accept a rotation successor)"
                return { content: `worker_report refused: registered coordinator is not in allowedCoordinators${hint}` }
              }
              if (attempt.kind === "idempotent") {
                const report = attempt.assignment.report
                log("report_idempotent", { assignment: attempt.assignment.id, worker: caller })
                return {
                  content: JSON.stringify({
                    ok: true,
                    idempotent: true,
                    assignmentID: attempt.assignment.id,
                    inboxID: report?.inboxID ?? null,
                    deliveryStatus: report?.deliveryStatus ?? "unknown",
                  }),
                }
              }
              const assignment = attempt.assignment
              const now = Date.now()
              let response: unknown
              try {
                response = await context.session!.prompt({
                  sessionID: assignment.coordinatorSessionID,
                  text,
                  delivery: "queue",
                  metadata: {
                    workerReport: {
                      assignmentID: assignment.id,
                      workerSessionID: caller,
                      hash: textHash,
                    },
                  },
                })
              } catch (error) {
                const msg = sanitizeError(error)
                recordFailedSend(assignment, msg, now)
                persistStateSafe(state, now, "report_send_failed")
                log("report_send_failed", { assignment: assignment.id, worker: caller, error: msg })
                return { content: `worker_report failed: coordinator delivery failed (${msg}); assignment remains open` }
              }
              const inboxID = extractInboxID(response)
              const buffered = inboxID
                ? recentInboxStatus.get(`${assignment.coordinatorSessionID}:${inboxID}`)
                : undefined
              finalizeReportAccepted(state, assignment, text, inboxID, now, buffered)
              clearGraceTimer(assignment.id)
              shadowProgress.delete(assignment.id)
              const persisted = persistStateSafe(state, now, "report")
              if (!persisted) {
                unpersistedReceipts.set(cacheKey, {
                  assignmentID: assignment.id,
                  inboxID: inboxID ?? null,
                  deliveryStatus: assignment.report?.deliveryStatus ?? "unknown",
                })
              }
              await alertIfCancelledAtAcceptance(state, assignment, now)
              log("report_accepted", {
                assignment: assignment.id,
                worker: caller,
                inboxID: inboxID ?? "unknown",
                delivery: assignment.report?.deliveryStatus ?? "unknown",
                persisted,
              })
              return {
                content: JSON.stringify({
                  ok: true,
                  assignmentID: assignment.id,
                  inboxID: inboxID ?? null,
                  deliveryStatus: assignment.report?.deliveryStatus ?? "unknown",
                  persisted,
                }),
              }
            })
          },
        })
        editor.add({
          name: "worker_report_status",
          description:
            "Show registered worker assignments, report delivery receipts, overdue/failed sends and event stream health. Caller sees assignments where it is coordinator or worker.",
          options: { codemode: true },
          input: {
            type: "object",
            properties: {
              includeTerminal: { type: "boolean", description: "Include reported/expired/failed assignments (default true)" },
            },
            additionalProperties: false,
          },
          execute: async (input: any, toolContext: any) => {
            const caller = typeof toolContext?.sessionID === "string" ? toolContext.sessionID : null
            try {
              const state = readStateSafe()
              const summary = buildStatusSummary(
                state,
                caller,
                options,
                { ...streamHealth },
                Date.now(),
                input?.includeTerminal !== false,
              )
              return { content: JSON.stringify(summary, null, 2) }
            } catch (error) {
              log("status_error", { error: sanitizeError(error) })
              return { content: "worker_report_status refused: state unavailable" }
            }
          },
        })
      })
      toolRegistration = registration
    }

    await registerTools()
    sweepTimer = setInterval(() => {
      void sweep().catch((error) => log("sweep_error", { error: sanitizeError(error) }))
    }, options.sweepMs)
    ;(sweepTimer as any).unref?.()
    void sweep().catch((error) => log("sweep_error", { error: sanitizeError(error) }))
    void streamLoop().catch((error) => log("stream_loop_error", { error: sanitizeError(error) }))

    log("active", {
      shadow: options.shadow,
      coordinators: options.allowedCoordinators.length,
      graceMs: options.graceMs,
      maxNudges: options.maxNudges,
      minNudgeFraction: options.minNudgeFraction,
      sweepMs: options.sweepMs,
    })

    return async () => {
      controller.abort()
      if (sweepTimer) clearInterval(sweepTimer)
      for (const timer of graceTimers.values()) clearTimeout(timer)
      graceTimers.clear()
      shadowProgress.clear()
      try {
        await toolRegistration?.dispose?.()
      } catch {}
    }
  },
})
