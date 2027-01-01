import { afterEach, describe, expect, mock, test } from "bun:test"
import { chmodSync, mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import {
  buildAlertText,
  emptyState,
  hashText,
  readState,
  writeState,
  type Assignment,
  type ReportingState,
} from "./logic"

const definitions: any[] = []
mock.module("@opencode/plugin", () => ({
  Plugin: {
    define(definition: any) {
      definitions.push(definition)
      return definition
    },
  },
}))

const plugin = (await import("./index.ts")).default as any

const REPORT = "Assignment: test task\nTests: 3 pass\nStatus: finished\nQuestion for Oracle: none"

type StreamEvent = { type: string; data?: Record<string, unknown>; durable?: Record<string, unknown>; id?: string }

function makeStream() {
  const queue: StreamEvent[] = []
  let waiting: ((value: IteratorResult<StreamEvent>) => void) | null = null
  let closed = false
  return {
    push(event: StreamEvent) {
      if (closed) return
      if (waiting) {
        const w = waiting
        waiting = null
        w({ value: event, done: false })
      } else queue.push(event)
    },
    close() {
      closed = true
      if (waiting) {
        const w = waiting
        waiting = null
        w({ value: undefined as any, done: true })
      }
    },
    iterable: {
      [Symbol.asyncIterator]() {
        return {
          next(): Promise<IteratorResult<StreamEvent>> {
            if (queue.length > 0) return Promise.resolve({ value: queue.shift()!, done: false })
            if (closed) return Promise.resolve({ value: undefined as any, done: true })
            return new Promise((resolve) => {
              waiting = resolve
            })
          },
        }
      },
    },
  }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

// Registered a minute before now with a minute left, so the default deadline share for the first
// nudge (25 % of the window) has already elapsed and the watchdog tests keep grace-only timing.
function makeAssignment(overrides: Partial<Assignment> = {}): Assignment {
  const now = Date.now()
  return {
    id: "wa_1",
    coordinatorSessionID: "ses_coord",
    workerSessionID: "ses_worker",
    title: "Test task",
    createdAt: now - 60000,
    updatedAt: now,
    deadlineAt: now + 60000,
    status: "open",
    nudgesSent: 0,
    failedSends: 0,
    escalations: [],
    ...overrides,
  }
}

function seedState(path: string, assignments: Assignment[]) {
  const state = emptyState()
  for (const a of assignments) state.assignments[a.id] = a
  writeState(path, state)
}

// An assignment whose deadline is `ms` away (registered a minute ago): the max-nudge escalation,
// which waits for the deadline, becomes observable within a test tick.
function nearDeadline(ms: number): Assignment {
  return makeAssignment({ deadlineAt: Date.now() + ms })
}

type SessionRecord = {
  id: string
  parentID?: string
  metadata?: Record<string, unknown>
  time?: { archived?: number | string | boolean; busy?: number; idle?: number }
}

type HarnessOpts = {
  options?: Record<string, unknown>
  assignments?: Assignment[]
  promptImpl?: (input: any, prompts: any[]) => Promise<any>
  subscribeImpl?: (opts: any, count: number) => AsyncIterable<any>
  sessions?: Record<string, SessionRecord>
  getImpl?: (input: { sessionID: string }, sessions: Map<string, SessionRecord>) => Promise<unknown>
  omitSessionGet?: boolean
  // Without listImpl the context has no session.list, as on an OpenCode without the parent-link lookup.
  listImpl?: (input: { parentID?: string; limit?: number }) => Promise<unknown>
}

function makeHarnessBase(opts: HarnessOpts = {}) {
  const dir = mkdtempSync(join(tmpdir(), "worker-reporting-plugin-"))
  const statePath = join(dir, "state.json")
  if (opts.assignments) seedState(statePath, opts.assignments)
  const stream = makeStream()
  const prompts: any[] = []
  const getCalls: Array<{ sessionID: string }> = []
  const listCalls: Array<{ parentID?: string; limit?: number }> = []
  const sessions = new Map<string, SessionRecord>(Object.entries(opts.sessions ?? {}))
  const tools = new Map<string, any>()
  const subscribeCalls: any[] = []
  const logs: string[] = []
  const origError = console.error
  console.error = (...args: any[]) => {
    logs.push(args.map(String).join(" "))
  }
  let subscribeCount = 0
  const sessionApi: any = {
    async prompt(input: any) {
      prompts.push(input)
      if (opts.promptImpl) return opts.promptImpl(input, prompts)
      return { id: `inbox_${prompts.length}`, sessionID: input.sessionID, delivery: input.delivery }
    },
  }
  if (!opts.omitSessionGet) {
    sessionApi.get = async (input: { sessionID: string }) => {
      getCalls.push(input)
      if (opts.getImpl) return opts.getImpl(input, sessions)
      const record = sessions.get(input?.sessionID)
      if (!record) throw new Error(`session not found: ${input?.sessionID}`)
      return record
    }
  }
  if (opts.listImpl) {
    sessionApi.list = async (input: { parentID?: string; limit?: number }) => {
      listCalls.push(input)
      return opts.listImpl!(input)
    }
  }
  const ctx: any = {
    options: {
      allowedCoordinators: ["ses_coord"],
      statePath,
      graceMs: 15,
      maxNudges: 1,
      sweepMs: 100000,
      reconnectMs: 15,
      maxReportChars: 5000,
      shadow: false,
      ...(opts.options ?? {}),
    },
    event: {
      subscribe(subscribeOpts: any) {
        subscribeCalls.push(subscribeOpts)
        subscribeCount += 1
        if (opts.subscribeImpl) return opts.subscribeImpl(subscribeOpts, subscribeCount)
        return stream.iterable
      },
    },
    session: sessionApi,
    tool: {
      async transform(cb: any) {
        cb({ add(tool: any) { tools.set(tool.name, tool) } })
        return { dispose() {} }
      },
    },
  }
  return {
    dir,
    statePath,
    ctx,
    stream,
    prompts,
    getCalls,
    listCalls,
    sessions,
    tools,
    subscribeCalls,
    logs,
    restore() {
      console.error = origError
      rmSync(dir, { recursive: true, force: true })
    },
  }
}

async function startHarness(opts: HarnessOpts = {}) {
  const base = makeHarnessBase(opts)
  const cleanup = await plugin.setup(base.ctx)
  return {
    ...base,
    async cleanup() {
      base.stream.close()
      await cleanup?.()
      base.restore()
    },
  }
}

const activeHarnesses: Array<{ cleanup: () => Promise<void> }> = []
function track<T extends { cleanup: () => Promise<void> }>(h: T): T {
  activeHarnesses.push(h)
  return h
}
afterEach(async () => {
  while (activeHarnesses.length) await activeHarnesses.pop()!.cleanup()
})

describe("plugin setup and tools", () => {
  test("registers tools and subscribes to execution + inbox events with signal", async () => {
    const h = track(await startHarness())
    expect(plugin.id).toBe("opencode.worker-reporting")
    expect(h.tools.has("worker_report")).toBe(true)
    expect(h.tools.has("worker_report_status")).toBe(true)
    expect(h.subscribeCalls.length).toBe(1)
    const sub = h.subscribeCalls[0]
    expect(sub.signal).toBeDefined()
    expect(sub.signal.aborted).toBe(false)
    expect(sub.types).toContain("session.execution.succeeded")
    expect(sub.types).toContain("session.execution.failed")
    expect(sub.types).toContain("session.execution.interrupted")
    expect(sub.types).toContain("session.inbox.enqueued")
    expect(sub.types).toContain("session.inbox.delivered")
    expect(sub.types).toContain("session.inbox.cancelled")
  })

  test("fails closed on bad options and malformed state", async () => {
    await expect(plugin.setup({ options: {}, event: { subscribe: () => ({}) }, session: { prompt: async () => ({}) }, tool: { transform: async () => ({}) } })).rejects.toThrow(/worker-reporting options/)
    const h = makeHarnessBase()
    try {
      writeState(h.statePath, emptyState())
      await expect(plugin.setup({ ...h.ctx, options: { ...h.ctx.options, statePath: join(h.dir, "bad.json") } })).resolves.toBeDefined()
      // malformed existing state
      const badPath = join(h.dir, "bad.json")
      const { writeFileSync } = await import("node:fs")
      writeFileSync(badPath, "{oops")
      await expect(plugin.setup({ ...h.ctx, options: { ...h.ctx.options, statePath: badPath } })).rejects.toThrow(/invalid state/)
    } finally {
      h.restore()
    }
  })
})

describe("worker_report tool", () => {
  test("routes registered report to coordinator with metadata and records receipt", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    const tool = h.tools.get("worker_report")
    const res = await tool.execute({ text: REPORT }, { sessionID: "ses_worker", agent: "free-worker" })
    const body = JSON.parse(res.content)
    expect(body).toMatchObject({ ok: true, assignmentID: "wa_1", inboxID: "inbox_1", deliveryStatus: "enqueued" })
    expect(h.prompts.length).toBe(1)
    expect(h.prompts[0].sessionID).toBe("ses_coord")
    expect(h.prompts[0].delivery).toBe("queue")
    expect(h.prompts[0].text).toBe(REPORT)
    expect(h.prompts[0].metadata.workerReport.assignmentID).toBe("wa_1")
    expect(h.prompts[0].metadata.workerReport.workerSessionID).toBe("ses_worker")
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.report?.inboxID).toBe("inbox_1")
    expect(a.report?.deliveryStatus).toBe("enqueued")
  })

  test("is idempotent for identical retries and refuses different text or unknown workers", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    const tool = h.tools.get("worker_report")
    const ctx = { sessionID: "ses_worker" }
    expect(JSON.parse((await tool.execute({ text: REPORT }, ctx)).content).ok).toBe(true)
    const dup = JSON.parse((await tool.execute({ text: REPORT }, ctx)).content)
    expect(dup.ok).toBe(true)
    expect(dup.idempotent).toBe(true)
    expect(h.prompts.length).toBe(1)
    const diff = await tool.execute({ text: "different report" }, ctx)
    expect(diff.content).toContain("refused")
    expect(diff.content).toContain("different content")
    const unknown = await tool.execute({ text: REPORT }, { sessionID: "ses_unknown" })
    expect(unknown.content).toContain("refused")
    expect(unknown.content).toContain("no open assignment")
    const noCaller = await tool.execute({ text: REPORT }, {})
    expect(noCaller.content).toContain("no calling session")
    const empty = await tool.execute({ text: "   " }, ctx)
    expect(empty.content).toContain("text is required")
  })

  test("failed coordinator send leaves assignment open with failedSends and retry works", async () => {
    let attempts = 0
    const h = track(
      await startHarness({
        assignments: [makeAssignment()],
        promptImpl: async () => {
          attempts += 1
          if (attempts === 1) throw new Error("coordinator unreachable token=secret")
          return { id: "inbox_retry", sessionID: "ses_coord" }
        },
      }),
    )
    const tool = h.tools.get("worker_report")
    const first = await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(first.content).toContain("worker_report failed")
    expect(first.content).not.toContain("secret")
    let a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("open")
    expect(a.failedSends).toBe(1)
    expect(a.lastError).toContain("redacted")
    const second = await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(JSON.parse(second.content).ok).toBe(true)
    a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.failedSends).toBe(1)
    expect(h.prompts.length).toBe(2)
  })

  test("delivery receipts are monotonic; late cancelled after delivered is ignored", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    const tool = h.tools.get("worker_report")
    const res = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res.inboxID).toBe("inbox_1")
    h.stream.push({ type: "session.inbox.enqueued", data: { sessionID: "ses_coord", inboxID: "inbox_other" } })
    h.stream.push({ type: "session.inbox.delivered", data: { sessionID: "ses_coord", inboxID: "inbox_1" } })
    await sleep(15)
    let a = readState(h.statePath).assignments.wa_1
    expect(a.report?.deliveryStatus).toBe("delivered")
    expect(a.report?.deliveredAt).toBeDefined()
    // Out-of-order/regressive events must not downgrade or flip delivered reports.
    h.stream.push({ type: "session.inbox.enqueued", data: { sessionID: "ses_coord", inboxID: "inbox_1" } })
    h.stream.push({ type: "session.inbox.cancelled", data: { sessionID: "ses_coord", inboxID: "inbox_1" } })
    await sleep(25)
    a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.report?.deliveryStatus).toBe("delivered")
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "report_delivery_cancelled").length).toBe(0)
  })

  test("cancelled before delivery marks delivery_failed and alerts coordinator once", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    const tool = h.tools.get("worker_report")
    const res = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res.inboxID).toBe("inbox_1")
    h.stream.push({ type: "session.inbox.cancelled", data: { sessionID: "ses_coord", inboxID: "inbox_1" } })
    await sleep(25)
    let a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("delivery_failed")
    expect(a.report?.deliveryStatus).toBe("cancelled")
    const alerts = h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "report_delivery_cancelled")
    expect(alerts.length).toBe(1)
    expect(alerts[0].sessionID).toBe("ses_coord")
    h.stream.push({ type: "session.inbox.cancelled", data: { sessionID: "ses_coord", inboxID: "inbox_1" } })
    await sleep(20)
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "report_delivery_cancelled").length).toBe(1)
  })

  test("delivery event buffered before worker_report returns is applied to the receipt", async () => {
    let first = true
    const h = track(
      await startHarness({
        assignments: [makeAssignment()],
        promptImpl: async (input) => {
          if (first && input.sessionID === "ses_coord") {
            first = false
            h.stream.push({ type: "session.inbox.delivered", data: { sessionID: "ses_coord", inboxID: "inbox_early" } })
            await sleep(8)
            return { id: "inbox_early", sessionID: "ses_coord" }
          }
          return { id: "inbox_other", sessionID: input.sessionID }
        },
      }),
    )
    const tool = h.tools.get("worker_report")
    const res = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res.ok).toBe(true)
    expect(res.inboxID).toBe("inbox_early")
    expect(res.deliveryStatus).toBe("delivered")
    const a = readState(h.statePath).assignments.wa_1
    expect(a.report?.deliveryStatus).toBe("delivered")
    expect(a.report?.deliveredAt).toBeDefined()
  })

  test("allowedCoordinators enforced for new, idempotent, and autonomous alert paths", async () => {
    const reportHash = hashText(REPORT)
    const badOpen = makeAssignment({ id: "wa_bad_open", coordinatorSessionID: "ses_bad" })
    const badReported = makeAssignment({
      id: "wa_bad_reported",
      workerSessionID: "ses_worker_done",
      coordinatorSessionID: "ses_bad",
      status: "reported",
      report: { hash: reportHash, length: REPORT.length, acceptedAt: 1000, inboxID: "inbox_bad", deliveryStatus: "delivered", updatedAt: 1000 },
    })
    const h = track(await startHarness({ assignments: [badOpen, badReported] }))
    const tool = h.tools.get("worker_report")
    const newAttempt = await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(newAttempt.content).toContain("refused")
    expect(newAttempt.content).toContain("coordinator is not in allowedCoordinators")
    const idem = await tool.execute({ text: REPORT }, { sessionID: "ses_worker_done" })
    expect(idem.content).toContain("refused")
    expect(idem.content).toContain("coordinator is not in allowedCoordinators")
    expect(h.prompts.length).toBe(0)
    // Autonomous run-end path must not nudge or alert for a disallowed coordinator.
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 500 } })
    await sleep(30)
    expect(h.prompts.length).toBe(0)
    const a = readState(h.statePath).assignments.wa_bad_open
    expect(a.escalations.map((e) => e.reason)).toContain("coordinator_not_allowed")
    expect(a.nudgesSent).toBe(0)
  })

  test("state write failure after coordinator send does not duplicate report; retry persists receipt", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    const tool = h.tools.get("worker_report")
    chmodSync(h.dir, 0o500)
    let first
    try {
      first = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    } finally {
      chmodSync(h.dir, 0o700)
    }
    expect(first.ok).toBe(true)
    expect(first.persisted).toBe(false)
    expect(first.inboxID).toBe("inbox_1")
    expect(h.prompts.length).toBe(1)
    // State still says open because persistence failed; delivered event buffers while no receipt exists on disk.
    expect(readState(h.statePath).assignments.wa_1.status).toBe("open")
    h.stream.push({ type: "session.inbox.delivered", data: { sessionID: "ses_coord", inboxID: "inbox_1" } })
    await sleep(15)
    const second = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(second.ok).toBe(true)
    expect(second.idempotent).toBe(true)
    expect(second.persisted).toBe(true)
    expect(second.deliveryStatus).toBe("delivered")
    expect(h.prompts.length).toBe(1)
    const recovered = readState(h.statePath).assignments.wa_1
    expect(recovered.status).toBe("reported")
    expect(recovered.report?.deliveryStatus).toBe("delivered")
    expect(recovered.report?.deliveredAt).toBeDefined()
  })
})

describe("cancellation buffered before worker_report returns", () => {
  const INBOX = "inbox_early"
  const FAR_FUTURE = 4102444800000 // fixed so alert text is comparable across harnesses
  const CANCEL_ALERT = "report_delivery_cancelled"
  const cancelAlerts = (h: { prompts: any[] }) => h.prompts.filter((p) => p.metadata?.workerReporting?.reason === CANCEL_ALERT)
  const inboxEvent = (type: string, seq: number, inboxID = INBOX) => ({ type, data: { sessionID: "ses_coord", inboxID }, durable: { seq } })

  // Drives the real plugin handlers in the buffered ordering: while the report prompt is still in
  // flight (no receipt exists yet), the server publishes an inbox event for the report's own inbox
  // ID. The stream loop handles events one at a time and each handler waits for the lock the report
  // holds, so exactly one event can be buffered before finalization; anything pushed afterwards is
  // applied through the post-receipt path once the receipt exists.
  async function startBuffered(
    events: string[],
    opts: { options?: Record<string, unknown>; otherPrompt?: (input: any, prompts: any[]) => Promise<any> } = {},
  ) {
    let first = true
    const h = track(
      await startHarness({
        options: opts.options,
        assignments: [makeAssignment({ deadlineAt: FAR_FUTURE })],
        promptImpl: async (input, prompts) => {
          if (first && input.metadata?.workerReport) {
            first = false
            events.forEach((type, i) => h.stream.push(inboxEvent(type, 700 + i)))
            await sleep(8)
            return { id: INBOX, sessionID: "ses_coord" }
          }
          if (opts.otherPrompt) return opts.otherPrompt(input, prompts)
          return { id: `inbox_${prompts.length}`, sessionID: input.sessionID }
        },
      }),
    )
    return h
  }

  test("a buffered cancellation finalizes delivery_failed and alerts the coordinator exactly once", async () => {
    const h = await startBuffered(["session.inbox.cancelled"])
    const tool = h.tools.get("worker_report")
    const res = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res).toMatchObject({ ok: true, assignmentID: "wa_1", inboxID: INBOX, deliveryStatus: "cancelled", persisted: true })
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("delivery_failed")
    expect(a.report?.deliveryStatus).toBe("cancelled")
    // The alert is part of finalization: it has been sent before the tool returns.
    const sent = cancelAlerts(h)
    expect(sent.length).toBe(1)
    expect(sent[0].sessionID).toBe("ses_coord")
    expect(sent[0].delivery).toBe("queue")
    expect(sent[0].metadata.workerReporting).toEqual({ assignmentID: "wa_1", reason: CANCEL_ALERT })
    expect(sent[0].text).toBe(buildAlertText(a, CANCEL_ALERT))
    expect(a.escalations).toEqual([{ reason: CANCEL_ALERT, at: expect.any(Number), sent: true }])
    // The inbox handler queued behind worker_report finds the receipt already cancelled and must not alert again.
    await sleep(25)
    expect(cancelAlerts(h).length).toBe(1)
    // Neither a redelivered duplicate nor a late fresh cancelled/delivered event may re-alert or change the receipt.
    h.stream.push(inboxEvent("session.inbox.cancelled", 701))
    h.stream.push(inboxEvent("session.inbox.cancelled", 800))
    h.stream.push(inboxEvent("session.inbox.delivered", 801))
    await sleep(25)
    expect(cancelAlerts(h).length).toBe(1)
    const after = readState(h.statePath).assignments.wa_1
    expect(after.status).toBe("delivery_failed")
    expect(after.report?.deliveryStatus).toBe("cancelled")
    expect(after.report?.deliveredAt).toBeUndefined()
    expect(after.escalations.length).toBe(1)
    // An identical retry is idempotent: no resend of the report and no second alert.
    const retry = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(retry).toMatchObject({ ok: true, idempotent: true, inboxID: INBOX, deliveryStatus: "cancelled" })
    expect(h.prompts.length).toBe(2) // the report + one alert
    const status = JSON.parse((await h.tools.get("worker_report_status").execute({}, { sessionID: "ses_coord" })).content)
    expect(status.assignments[0]).toMatchObject({ id: "wa_1", status: "delivery_failed", report: { deliveryStatus: "cancelled" } })
    expect(status.assignments[0].escalations.map((e: any) => e.reason)).toEqual([CANCEL_ALERT])
  })

  test("the buffered-cancellation alert is identical to the post-receipt cancellation alert", async () => {
    const buffered = await startBuffered(["session.inbox.cancelled"])
    expect(JSON.parse((await buffered.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content).deliveryStatus).toBe("cancelled")
    const late = track(await startHarness({ assignments: [makeAssignment({ deadlineAt: FAR_FUTURE })] }))
    const res = JSON.parse((await late.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    late.stream.push(inboxEvent("session.inbox.cancelled", 900, res.inboxID))
    await sleep(25)
    const [fromBuffered] = cancelAlerts(buffered)
    const [fromReceipt] = cancelAlerts(late)
    expect(fromReceipt).toBeDefined()
    expect(fromBuffered.text).toBe(fromReceipt.text)
    expect(fromBuffered.text).toContain(`reason=${CANCEL_ALERT}`)
    expect(fromBuffered.text).toContain("status=delivery_failed")
    expect(fromBuffered.sessionID).toBe(fromReceipt.sessionID)
    expect(fromBuffered.delivery).toBe(fromReceipt.delivery)
    expect(fromBuffered.metadata).toEqual(fromReceipt.metadata)
    expect(cancelAlerts(buffered).length).toBe(1)
    expect(cancelAlerts(late).length).toBe(1)
  })

  test("a buffered delivery stays delivered through a late cancellation: reported, no alert", async () => {
    const h = await startBuffered(["session.inbox.delivered"])
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res.deliveryStatus).toBe("delivered")
    await sleep(25)
    let a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.report?.deliveryStatus).toBe("delivered")
    expect(a.report?.deliveredAt).toBeDefined()
    expect(a.escalations).toEqual([])
    expect(cancelAlerts(h).length).toBe(0)
    // A cancellation observed after the receipt exists cannot flip a delivered (terminal) report either.
    h.stream.push(inboxEvent("session.inbox.cancelled", 710))
    await sleep(25)
    a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.report?.deliveryStatus).toBe("delivered")
    expect(cancelAlerts(h).length).toBe(0)
    expect(h.prompts.length).toBe(1)
  })

  test("enqueued buffered during the prompt, cancelled after the receipt: one alert via the receipt path", async () => {
    const h = await startBuffered(["session.inbox.enqueued"])
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res.deliveryStatus).toBe("enqueued")
    expect(readState(h.statePath).assignments.wa_1.status).toBe("reported")
    expect(cancelAlerts(h).length).toBe(0)
    await sleep(20)
    h.stream.push(inboxEvent("session.inbox.cancelled", 710))
    await sleep(25)
    expect(cancelAlerts(h).length).toBe(1)
    expect(readState(h.statePath).assignments.wa_1.status).toBe("delivery_failed")
  })

  test("shadow mode logs the buffered-cancellation alert instead of sending it", async () => {
    const h = await startBuffered(["session.inbox.cancelled"], { options: { shadow: true } })
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res).toMatchObject({ ok: true, deliveryStatus: "cancelled", persisted: true })
    await sleep(25)
    expect(h.prompts.length).toBe(1) // only the explicit report
    expect(cancelAlerts(h).length).toBe(0)
    expect(h.logs.filter((l) => l.includes("shadow_would_alert") && l.includes(`reason=${CANCEL_ALERT}`)).length).toBe(1)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("delivery_failed")
    expect(a.escalations).toEqual([])
  })

  test("a failing buffered-cancellation alert never fails the report; recorded as unsent, not retried", async () => {
    const h = await startBuffered(["session.inbox.cancelled"], {
      otherPrompt: async () => {
        throw new Error("coordinator inbox closed token=secret")
      },
    })
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res).toMatchObject({ ok: true, deliveryStatus: "cancelled", persisted: true })
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("delivery_failed")
    expect(a.failedSends).toBe(1)
    expect(a.lastError).not.toContain("secret")
    expect(a.escalations).toEqual([{ reason: CANCEL_ALERT, at: expect.any(Number), sent: false, detail: a.lastError }])
    expect(h.logs.some((l) => l.includes("alert_failed") && l.includes(`reason=${CANCEL_ALERT}`))).toBe(true)
    await sleep(25)
    expect(cancelAlerts(h).length).toBe(1) // one attempt
    expect(h.prompts.length).toBe(2)
  })

  test("cancellation arriving while the receipt is unpersisted alerts once on the recovery retry", async () => {
    const h = await startBuffered(["session.inbox.enqueued"])
    const tool = h.tools.get("worker_report")
    chmodSync(h.dir, 0o500)
    let first
    try {
      first = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    } finally {
      chmodSync(h.dir, 0o700)
    }
    expect(first).toMatchObject({ ok: true, persisted: false, inboxID: INBOX, deliveryStatus: "enqueued" })
    expect(cancelAlerts(h).length).toBe(0)
    // No receipt on disk yet: the cancellation is buffered and merged into the in-memory receipt only.
    h.stream.push(inboxEvent("session.inbox.cancelled", 720))
    await sleep(20)
    expect(cancelAlerts(h).length).toBe(0)
    const second = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(second).toMatchObject({ ok: true, idempotent: true, persisted: true, inboxID: INBOX, deliveryStatus: "cancelled" })
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("delivery_failed")
    expect(a.report?.deliveryStatus).toBe("cancelled")
    expect(cancelAlerts(h).length).toBe(1)
    expect(h.prompts.length).toBe(2) // the report was not resent; one alert
    await sleep(20)
    expect(cancelAlerts(h).length).toBe(1)
  })

  test("cancellation buffered at an unpersisted first attempt alerts once; the retry does not re-alert", async () => {
    const h = await startBuffered(["session.inbox.cancelled"])
    const tool = h.tools.get("worker_report")
    chmodSync(h.dir, 0o500)
    let first
    try {
      first = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    } finally {
      chmodSync(h.dir, 0o700)
    }
    expect(first).toMatchObject({ ok: true, persisted: false, inboxID: INBOX, deliveryStatus: "cancelled" })
    expect(cancelAlerts(h).length).toBe(1)
    const second = JSON.parse((await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(second).toMatchObject({ ok: true, idempotent: true, persisted: true, deliveryStatus: "cancelled" })
    expect(h.prompts.length).toBe(2) // the report was not resent; no second alert
    expect(readState(h.statePath).assignments.wa_1.status).toBe("delivery_failed")
    // The retry restores the alert record that the failed state write dropped, without resending:
    // the record keeps the original attempt time while the assignment's updatedAt stays monotonic.
    const restored = readState(h.statePath).assignments.wa_1
    expect(restored.escalations).toEqual([{ reason: CANCEL_ALERT, at: expect.any(Number), sent: true }])
    expect(restored.escalations[0].at).toBeLessThan(restored.report!.acceptedAt)
    expect(restored.updatedAt).toBeGreaterThanOrEqual(restored.report!.acceptedAt)
    expect(h.logs.filter((l) => l.includes("alert_record_restored") && l.includes(`reason=${CANCEL_ALERT}`)).length).toBe(1)
  })

  test("allowedCoordinators: a disallowed coordinator is refused before any send, so nothing is buffered or alerted", async () => {
    const h = await startBuffered(["session.inbox.cancelled"], { options: { allowedCoordinators: ["ses_other"] } })
    const res = await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(res.content).toContain("refused")
    expect(res.content).toContain("allowedCoordinators")
    expect(h.prompts.length).toBe(0)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("open")
    expect(a.report).toBeUndefined()
  })

  test("a buffered cancellation ends the assignment: no nudge or escalation follows from the watchdog", async () => {
    const h = await startBuffered(["session.inbox.cancelled"], { options: { graceMs: 60 } })
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 730 } })
    await sleep(5)
    await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    await sleep(150)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("delivery_failed")
    expect(a.nudgesSent).toBe(0)
    expect(h.prompts.filter((p) => p.sessionID === "ses_worker").length).toBe(0)
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "max_nudges_exceeded").length).toBe(0)
    expect(cancelAlerts(h).length).toBe(1)
    expect(h.prompts.length).toBe(2)
  })
})

describe("cancellation alert reconciliation (sweep)", () => {
  const CANCEL_ALERT = "report_delivery_cancelled"
  const cancelAlerts = (h: { prompts: any[] }) => h.prompts.filter((p) => p.metadata?.workerReporting?.reason === CANCEL_ALERT)
  const receipt = (inboxID: string, deliveryStatus: "cancelled" | "delivered" = "cancelled"): Assignment["report"] => ({
    hash: "abc",
    length: 3,
    acceptedAt: 1,
    inboxID,
    deliveryStatus,
    updatedAt: 1,
  })

  test("the sweep alerts once for delivery_failed assignments whose cancellation alert was never recorded", async () => {
    const missed = makeAssignment({ id: "wa_missed", workerSessionID: "ses_w1", status: "delivery_failed", report: receipt("inbox_m") })
    const alerted = makeAssignment({
      id: "wa_alerted",
      workerSessionID: "ses_w2",
      status: "delivery_failed",
      report: receipt("inbox_a"),
      escalations: [{ reason: CANCEL_ALERT, at: 1, sent: true }],
    })
    const failedOnce = makeAssignment({
      id: "wa_failed",
      workerSessionID: "ses_w3",
      status: "delivery_failed",
      report: receipt("inbox_f"),
      escalations: [{ reason: CANCEL_ALERT, at: 1, sent: false }],
    })
    const inconsistent = makeAssignment({ id: "wa_bad", workerSessionID: "ses_w4", status: "delivery_failed", report: receipt("inbox_b", "delivered") })
    const h = track(await startHarness({ assignments: [missed, alerted, failedOnce, inconsistent], options: { sweepMs: 15 } }))
    await sleep(70)
    const sent = cancelAlerts(h)
    expect(sent.length).toBe(1)
    expect(sent[0].sessionID).toBe("ses_coord")
    expect(sent[0].text).toContain("wa_missed")
    expect(sent[0].text).toContain(`reason=${CANCEL_ALERT}`)
    expect(readState(h.statePath).assignments.wa_missed.escalations).toEqual([{ reason: CANCEL_ALERT, at: expect.any(Number), sent: true }])
    // An alert already attempted (sent or failed) is neither repeated nor retried.
    expect(readState(h.statePath).assignments.wa_alerted.escalations.length).toBe(1)
    expect(readState(h.statePath).assignments.wa_failed.escalations.length).toBe(1)
    expect(readState(h.statePath).assignments.wa_bad.escalations).toEqual([])
    expect(h.logs.filter((l) => l.includes("cancellation_alert_reconciled")).length).toBe(1)
    await sleep(40) // several more sweeps
    expect(cancelAlerts(h).length).toBe(1)
    expect(h.prompts.length).toBe(1)
  })

  test("shadow mode logs the reconciled alert once and sends nothing", async () => {
    const missed = makeAssignment({ status: "delivery_failed", report: receipt("inbox_m") })
    const h = track(await startHarness({ assignments: [missed], options: { shadow: true, sweepMs: 15 } }))
    await sleep(70)
    expect(h.prompts.length).toBe(0)
    expect(h.logs.filter((l) => l.includes("shadow_would_alert") && l.includes(`reason=${CANCEL_ALERT}`)).length).toBe(1)
    expect(readState(h.statePath).assignments.wa_1.escalations).toEqual([])
  })

  test("a disallowed coordinator gets no reconciled alert; the refusal is recorded", async () => {
    const missed = makeAssignment({ status: "delivery_failed", coordinatorSessionID: "ses_bad", report: receipt("inbox_m") })
    const h = track(await startHarness({ assignments: [missed], options: { sweepMs: 15 } }))
    await sleep(70)
    expect(h.prompts.length).toBe(0)
    expect(readState(h.statePath).assignments.wa_1.escalations.map((e) => e.reason)).toEqual(["coordinator_not_allowed"])
  })

  test("an alert whose state write failed is not resent; the next attempt restores its record", async () => {
    const h = track(await startHarness({ options: { sweepMs: 15 } }))
    // Seed after setup so the first sweep that sees the assignment runs with the directory read-only.
    seedState(h.statePath, [makeAssignment({ deadlineAt: Date.now() - 1000 })])
    chmodSync(h.dir, 0o500)
    try {
      await sleep(45)
    } finally {
      chmodSync(h.dir, 0o700)
    }
    const expired = h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "deadline_expired")
    expect(expired.length).toBe(1)
    expect(h.logs.some((l) => l.includes("state_write_failed"))).toBe(true)
    expect(readState(h.statePath).assignments.wa_1.status).toBe("open") // nothing persisted
    await sleep(45) // the next sweep re-derives the expiry and restores the record without resending
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "deadline_expired").length).toBe(1)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("expired")
    expect(a.escalations).toEqual([{ reason: "deadline_expired", at: expect.any(Number), sent: true }])
  })
})

describe("watchdog and assignment isolation", () => {
  test("run end nudges once, then escalates once at the deadline, with no loop", async () => {
    const h = track(await startHarness({ assignments: [nearDeadline(70)] }))
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 1 } })
    await sleep(25)
    const nudges = h.prompts.filter((p) => p.sessionID === "ses_worker")
    expect(nudges.length).toBe(1)
    expect(nudges[0].text).toContain("worker_report")
    expect(nudges[0].delivery).toBe("queue")
    let a = readState(h.statePath).assignments.wa_1
    expect(a.nudgesSent).toBe(1)
    await sleep(25)
    // The nudge budget is spent before the deadline: no escalation yet.
    expect(h.prompts.filter((p) => p.sessionID === "ses_coord").length).toBe(0)
    await sleep(70)
    const alerts = h.prompts.filter((p) => p.sessionID === "ses_coord")
    expect(alerts.length).toBe(1)
    expect(alerts[0].metadata.workerReporting.reason).toBe("max_nudges_exceeded")
    expect(alerts[0].text).toContain("wa_1")
    a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("expired")
    expect(a.escalations.map((e) => e.reason)).toEqual(["max_nudges_exceeded"])
    await sleep(30)
    expect(h.prompts.length).toBe(2)
  })

  test("report before grace suppresses nudge; report after nudge suppresses escalation", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    const tool = h.tools.get("worker_report")
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 10 } })
    await sleep(5)
    await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })
    await sleep(35)
    expect(h.prompts.filter((p) => p.sessionID === "ses_worker").length).toBe(0)
    expect(h.prompts.filter((p) => p.sessionID === "ses_coord").length).toBe(1) // the report only

    const h2 = track(await startHarness({ assignments: [makeAssignment()] }))
    h2.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 11 } })
    await sleep(22)
    expect(h2.prompts.filter((p) => p.sessionID === "ses_worker").length).toBe(1)
    await h2.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    await sleep(35)
    expect(h2.prompts.filter((p) => p.sessionID === "ses_worker").length).toBe(1)
    expect(h2.prompts.filter((p) => p.sessionID === "ses_coord").length).toBe(1) // report, no escalation
    expect(readState(h2.statePath).assignments.wa_1.escalations).toEqual([])
  })

  test("duplicate end events are ignored and failed/interrupted never auto-wake", async () => {
    const h = track(
      await startHarness({
        assignments: [nearDeadline(70), makeAssignment({ id: "wa_2", workerSessionID: "ses_worker2" })],
      }),
    )
    const evt = { type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 20 } }
    h.stream.push(evt)
    h.stream.push(evt)
    await sleep(22)
    expect(h.prompts.filter((p) => p.sessionID === "ses_worker").length).toBe(1)
    await sleep(60)
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "max_nudges_exceeded").length).toBe(1)

    h.stream.push({ type: "session.execution.failed", data: { sessionID: "ses_worker2" }, durable: { seq: 21 } })
    await sleep(20)
    expect(h.prompts.filter((p) => p.sessionID === "ses_worker2").length).toBe(0)
    let b = readState(h.statePath).assignments.wa_2
    expect(b.status).toBe("run_failed")
    expect(b.escalations.map((e) => e.reason)).toEqual(["run_failed"])
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "run_failed").length).toBe(1)
  })

  test("two workers are isolated: report for A does not close or clear B", async () => {
    const h = track(
      await startHarness({
        assignments: [
          makeAssignment({ id: "wa_a", workerSessionID: "ses_a" }),
          makeAssignment({ id: "wa_b", workerSessionID: "ses_b", deadlineAt: Date.now() + 70 }),
        ],
      }),
    )
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_a" })).content)
    expect(res.ok).toBe(true)
    let state = readState(h.statePath)
    expect(state.assignments.wa_a.status).toBe("reported")
    expect(state.assignments.wa_b.status).toBe("open")
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_b" }, durable: { seq: 30 } })
    await sleep(22)
    expect(h.prompts.filter((p) => p.sessionID === "ses_b").length).toBe(1)
    expect(h.prompts.filter((p) => p.sessionID === "ses_a").length).toBe(0)
    await sleep(65)
    state = readState(h.statePath)
    expect(state.assignments.wa_b.escalations.map((e) => e.reason)).toEqual(["max_nudges_exceeded"])
  })

  test("deadline sweep expires open assignments once and alerts; late report refused", async () => {
    const deadlineAt = Date.now() + 25
    const h = track(await startHarness({ assignments: [makeAssignment({ deadlineAt })], options: { sweepMs: 15 } }))
    await sleep(90)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("expired")
    const alerts = h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "deadline_expired")
    expect(alerts.length).toBe(1)
    expect(alerts[0].sessionID).toBe("ses_coord")
    const late = await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(late.content).toContain("refused")
    expect(late.content).toContain("no open assignment")
    await sleep(40)
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "deadline_expired").length).toBe(1)
  })

  test("nudge failure records failedSends and alerts coordinator once", async () => {
    const h = track(
      await startHarness({
        assignments: [makeAssignment()],
        promptImpl: async (input) => {
          if (input.sessionID === "ses_worker") throw new Error("worker inbox closed")
          return { id: `inbox_${input.sessionID}`, sessionID: input.sessionID }
        },
      }),
    )
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 40 } })
    await sleep(35)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.failedSends).toBe(1)
    expect(a.escalations.map((e) => e.reason)).toEqual(["nudge_failed"])
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "nudge_failed").length).toBe(1)
    await sleep(30)
    expect(h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "nudge_failed").length).toBe(1)
  })

  test("shadow mode suppresses autonomous nudges/alerts but worker_report still works", async () => {
    const h = track(await startHarness({ assignments: [nearDeadline(70)], options: { shadow: true } }))
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 50 } })
    await sleep(110)
    expect(h.prompts.length).toBe(0)
    expect(h.logs.some((l) => l.includes("shadow_would_nudge"))).toBe(true)
    expect(h.logs.some((l) => l.includes("shadow_would_escalate"))).toBe(true)
    const res = await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(JSON.parse(res.content).ok).toBe(true)
    expect(h.prompts.length).toBe(1)
    expect(h.prompts[0].sessionID).toBe("ses_coord")

    const deadlineAt = Date.now() + 20
    const h2 = track(
      await startHarness({ assignments: [makeAssignment({ deadlineAt })], options: { shadow: true, sweepMs: 15 } }),
    )
    await sleep(70)
    expect(readState(h2.statePath).assignments.wa_1.status).toBe("expired")
    expect(h2.prompts.length).toBe(0)
    expect(h2.logs.some((l) => l.includes("shadow_would_alert"))).toBe(true)
  })

  test("reload reconciles persisted open and reported assignments", async () => {
    const past = Date.now() - 1000
    const h = track(
      await startHarness({
        assignments: [
          makeAssignment({ id: "wa_open", workerSessionID: "ses_open", deadlineAt: past }),
          makeAssignment({
            id: "wa_done",
            workerSessionID: "ses_done",
            deadlineAt: past,
            status: "reported",
            report: { hash: "abc", length: 3, acceptedAt: past, inboxID: "inbox_old", deliveryStatus: "delivered", updatedAt: past },
          }),
        ],
        options: { sweepMs: 15 },
      }),
    )
    await sleep(40)
    const state = readState(h.statePath)
    expect(state.assignments.wa_open.status).toBe("expired")
    expect(state.assignments.wa_done.status).toBe("reported")
    const alerts = h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "deadline_expired")
    expect(alerts.length).toBe(1)
    expect(alerts[0].text).toContain("wa_open")
    expect(alerts[0].text).not.toContain("wa_done")
  })

  test("multiple open assignments for one worker do not nudge; one deduped repair alert", async () => {
    const h = track(
      await startHarness({
        assignments: [
          makeAssignment({ id: "wa_m1", workerSessionID: "ses_w_multi" }),
          makeAssignment({ id: "wa_m2", workerSessionID: "ses_w_multi" }),
        ],
      }),
    )
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_w_multi" }, durable: { seq: 600 } })
    await sleep(30)
    expect(h.prompts.filter((p) => p.sessionID === "ses_w_multi").length).toBe(0)
    const alerts = h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "multiple_open_assignments")
    expect(alerts.length).toBe(1)
    expect(alerts[0].text).toContain("wa_m1")
    expect(alerts[0].text).toContain("wa_m2")
    expect(h.logs.some((l) => l.includes("multiple_open_assignments"))).toBe(true)
  })

  test("stream ending normally records health and reconnects", async () => {
    let calls = 0
    const h = track(
      await startHarness({
        options: { reconnectMs: 10 },
        subscribeImpl: (opts, count) => {
          calls = count
          if (count === 1) {
            return (async function* () {
              // ends normally without events
            })()
          }
          return (async function* () {
            while (!opts.signal.aborted) await sleep(5)
          })()
        },
      }),
    )
    await sleep(60)
    expect(calls).toBeGreaterThanOrEqual(2)
    const status = JSON.parse((await h.tools.get("worker_report_status").execute({}, { sessionID: "ses_coord" })).content)
    expect(status.stream.errorCount).toBeGreaterThanOrEqual(1)
    expect(status.stream.lastError).toBe("stream_ended")
    expect(status.stream.connected).toBe(true)
  })

  test("status tool filters by caller and includes receipts/overdue/failures", async () => {
    const overdue = makeAssignment({ id: "wa_overdue", deadlineAt: Date.now() - 1000, failedSends: 2, lastError: "send failed" })
    const other = makeAssignment({ id: "wa_other", coordinatorSessionID: "ses_other_coord", workerSessionID: "ses_other" })
    const h = track(await startHarness())
    // Seed after setup so the immediate startup sweep does not expire the fixture before status is read.
    seedState(h.statePath, [overdue, other])
    const tool = h.tools.get("worker_report_status")
    const asCoord = JSON.parse((await tool.execute({}, { sessionID: "ses_coord" })).content)
    expect(asCoord.assignments.map((a: any) => a.id)).toEqual(["wa_overdue"])
    expect(asCoord.assignments[0].overdue).toBe(true)
    expect(asCoord.assignments[0].failedSends).toBe(2)
    expect(asCoord.stream.connected).toBe(true)
    const asWorker = JSON.parse((await tool.execute({}, { sessionID: "ses_worker" })).content)
    expect(asWorker.assignments.map((a: any) => a.id)).toEqual(["wa_overdue"])
    const asUnknown = JSON.parse((await tool.execute({}, { sessionID: "ses_unknown" })).content)
    expect(asUnknown.assignments).toEqual([])
  })

  test("stream failure updates health and reconnects", async () => {
    let calls = 0
    const h = track(
      await startHarness({
        options: { reconnectMs: 10 },
        subscribeImpl: (opts, count) => {
          calls = count
          if (count === 1) {
            return (async function* () {
              throw new Error("stream broken")
            })()
          }
          return (async function* () {
            while (!opts.signal.aborted) await sleep(5)
          })()
        },
      }),
    )
    await sleep(50)
    expect(calls).toBeGreaterThanOrEqual(2)
    const status = JSON.parse((await h.tools.get("worker_report_status").execute({}, { sessionID: "ses_coord" })).content)
    expect(status.stream.errorCount).toBeGreaterThanOrEqual(1)
    expect(status.stream.lastError).toBe("stream broken")
    expect(status.stream.connected).toBe(true)
  })
})

describe("nudge timing and delegating workers", () => {
  const RUN_END = { type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 800 } }
  const workerPrompts = (h: { prompts: any[] }) => h.prompts.filter((p) => p.sessionID === "ses_worker")
  const coordinatorPrompts = (h: { prompts: any[] }) => h.prompts.filter((p) => p.sessionID === "ses_coord")
  const busyChild = (): SessionRecord => {
    const now = Date.now()
    return { id: "ses_child", parentID: "ses_worker", time: { busy: now, idle: now - 1000 } }
  }
  const endRun = (child: SessionRecord) => {
    // busy persists after the run; idle is set when the execution ends, so busy <= idle means idle.
    const ended = Date.now()
    child.time = { busy: ended - 5000, idle: ended }
  }

  test("a worker idle with a busy child is not nudged; it is nudged once the child is idle", async () => {
    const child = busyChild()
    const h = track(
      await startHarness({
        assignments: [makeAssignment()],
        listImpl: async (input) => ({ data: input.parentID === "ses_worker" ? [child] : [], cursor: {} }),
      }),
    )
    h.stream.push(RUN_END)
    await sleep(60)
    expect(workerPrompts(h).length).toBe(0)
    expect(coordinatorPrompts(h).length).toBe(0)
    expect(h.listCalls.length).toBeGreaterThan(0)
    expect(h.listCalls.every((c) => c.parentID === "ses_worker")).toBe(true)
    expect(h.logs.some((l) => l.includes("nudge_deferred") && l.includes("busy_children"))).toBe(true)
    endRun(child)
    await sleep(45)
    expect(workerPrompts(h).length).toBe(1)
    expect(readState(h.statePath).assignments.wa_1.nudgesSent).toBe(1)
    // The escalation waits for the deadline.
    expect(coordinatorPrompts(h).length).toBe(0)
  })

  test("the first nudge waits for the default share of the deadline (25 %)", async () => {
    const now = Date.now()
    const h = track(await startHarness({ assignments: [makeAssignment({ createdAt: now, deadlineAt: now + 200 })] }))
    h.stream.push(RUN_END)
    // Grace (15ms) has passed, a quarter of the window (50ms) has not.
    await sleep(35)
    expect(h.prompts.length).toBe(0)
    expect(h.logs.some((l) => l.includes("nudge_deferred") && l.includes("deadline_share"))).toBe(true)
    await sleep(70)
    expect(workerPrompts(h).length).toBe(1)
    expect(coordinatorPrompts(h).length).toBe(0)
  })

  test("no escalation before the deadline; one after it when the report is still missing", async () => {
    const h = track(await startHarness({ assignments: [nearDeadline(80)] }))
    h.stream.push(RUN_END)
    await sleep(45)
    expect(workerPrompts(h).length).toBe(1)
    expect(coordinatorPrompts(h).length).toBe(0)
    expect(readState(h.statePath).assignments.wa_1.status).toBe("open")
    await sleep(80)
    const alerts = coordinatorPrompts(h)
    expect(alerts.length).toBe(1)
    expect(alerts[0].metadata.workerReporting.reason).toBe("max_nudges_exceeded")
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("expired")
    expect(a.escalations.map((e) => e.reason)).toEqual(["max_nudges_exceeded"])
    await sleep(60)
    expect(h.prompts.length).toBe(2)
  })

  test("the deadline sweep raises max_nudges_exceeded once when the nudge budget was already spent", async () => {
    const past = Date.now() - 1000
    const h = track(
      await startHarness({
        assignments: [makeAssignment({ createdAt: past - 60000, deadlineAt: past, nudgesSent: 1 })],
        options: { sweepMs: 15 },
      }),
    )
    await sleep(40)
    expect(readState(h.statePath).assignments.wa_1.status).toBe("expired")
    const alerts = coordinatorPrompts(h)
    expect(alerts.length).toBe(1)
    expect(alerts[0].metadata.workerReporting.reason).toBe("max_nudges_exceeded")
  })

  test("minNudgeFraction: 0 keeps the old timing: nudge at run end plus grace", async () => {
    const now = Date.now()
    const h = track(
      await startHarness({
        assignments: [makeAssignment({ createdAt: now, deadlineAt: now + 60000 })],
        options: { minNudgeFraction: 0 },
      }),
    )
    h.stream.push(RUN_END)
    await sleep(30)
    expect(workerPrompts(h).length).toBe(1)
    expect(coordinatorPrompts(h).length).toBe(0)
  })

  test("a report still closes the assignment while the nudge is deferred for busy children", async () => {
    const child = busyChild()
    const h = track(
      await startHarness({
        assignments: [nearDeadline(80)],
        listImpl: async () => ({ data: [child], cursor: {} }),
      }),
    )
    h.stream.push(RUN_END)
    await sleep(30)
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res.ok).toBe(true)
    endRun(child)
    await sleep(110)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.escalations).toEqual([])
    expect(h.prompts.length).toBe(1)
    expect(h.prompts[0].sessionID).toBe("ses_coord")
  })

  test("without session.list the parent link is unreadable: logged, and the nudge keeps today's timing", async () => {
    const h = track(await startHarness({ assignments: [makeAssignment()] }))
    h.stream.push(RUN_END)
    await sleep(30)
    expect(workerPrompts(h).length).toBe(1)
    expect(h.logs.some((l) => l.includes("child_sessions_unreadable"))).toBe(true)
  })

  test("a failing session.list falls back the same way", async () => {
    const h = track(
      await startHarness({
        assignments: [makeAssignment()],
        listImpl: async () => {
          throw new Error("session list unavailable")
        },
      }),
    )
    h.stream.push(RUN_END)
    await sleep(30)
    expect(workerPrompts(h).length).toBe(1)
    expect(h.logs.some((l) => l.includes("child_sessions_unreadable"))).toBe(true)
  })
})

describe("rotation successors", () => {
  const HANDOFF = "opencode.session-handoff"
  const ARCHIVED_AT = 4102444800000
  const ALLOWED = "ses_coord" // the harness default allowlist entry
  type Handoff = { rotatedFrom?: string; rotatedTo?: string }
  type Row = { id: string; handoff?: Handoff; archived?: boolean }

  // Builds the sessions table the harness session.get mock serves. A row with no `handoff` still
  // carries the metadata key with an empty object, matching a session the rotation wizard touched
  // incompletely; rows without `archived` have no time.archived at all.
  function sessionsOf(rows: Row[]): Record<string, SessionRecord> {
    const sessions: Record<string, SessionRecord> = {}
    for (const row of rows) {
      sessions[row.id] = {
        id: row.id,
        metadata: { [HANDOFF]: { ...(row.handoff ?? {}) } },
        ...(row.archived ? { time: { archived: ARCHIVED_AT } } : {}),
      }
    }
    return sessions
  }

  // The happy bidirectional pair used by the acceptance tests: assignment coordinator ses_succ
  // rotated from the allowlisted session, which is archived and stamped rotatedTo back.
  const successorPair: Row[] = [
    { id: "ses_succ", handoff: { rotatedFrom: ALLOWED } },
    { id: ALLOWED, handoff: { rotatedTo: "ses_succ" }, archived: true },
  ]

  async function startRefusal(rows: Row[], opts: HarnessOpts = {}) {
    const h = track(
      await startHarness({
        options: { allowRotationSuccessors: true },
        assignments: [makeAssignment({ coordinatorSessionID: "ses_succ" })],
        sessions: sessionsOf(rows),
        ...opts,
      }),
    )
    const res = await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(res.content).toContain("refused")
    expect(res.content).toContain("coordinator is not in allowedCoordinators")
    expect(h.prompts.length).toBe(0)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("open")
    return h
  }

  test("worker_report routes to an accepted rotation successor end-to-end", async () => {
    const h = track(
      await startHarness({
        options: { allowRotationSuccessors: true },
        assignments: [makeAssignment({ coordinatorSessionID: "ses_succ" })],
        sessions: sessionsOf(successorPair),
      }),
    )
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })).content)
    expect(res).toMatchObject({ ok: true, assignmentID: "wa_1", inboxID: "inbox_1", deliveryStatus: "enqueued" })
    expect(h.prompts.length).toBe(1)
    expect(h.prompts[0].sessionID).toBe("ses_succ")
    expect(h.prompts[0].delivery).toBe("queue")
    expect(h.prompts[0].metadata.workerReport.assignmentID).toBe("wa_1")
    expect(h.prompts[0].text).toBe(REPORT)
    // Lineage was actually consulted, not silently skipped.
    expect(h.getCalls.map((c) => c.sessionID)).toContain("ses_succ")
    expect(h.getCalls.map((c) => c.sessionID)).toContain(ALLOWED)
    const a = readState(h.statePath).assignments.wa_1
    expect(a.status).toBe("reported")
    expect(a.report?.inboxID).toBe("inbox_1")
    expect(a.escalations.map((e) => e.reason)).not.toContain("coordinator_not_allowed")
  })

  test("accepts a chain of two rotations rooted at the allowlisted predecessor", async () => {
    const h = track(
      await startHarness({
        options: { allowRotationSuccessors: true },
        assignments: [makeAssignment({ id: "wa_chain", coordinatorSessionID: "ses_succ2", workerSessionID: "ses_w_chain" })],
        sessions: sessionsOf([
          { id: "ses_succ2", handoff: { rotatedFrom: "ses_succ1" } },
          { id: "ses_succ1", handoff: { rotatedFrom: ALLOWED, rotatedTo: "ses_succ2" }, archived: true },
          { id: ALLOWED, handoff: { rotatedTo: "ses_succ1" }, archived: true },
        ]),
      }),
    )
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_w_chain" })).content)
    expect(res.ok).toBe(true)
    expect(h.prompts.length).toBe(1)
    expect(h.prompts[0].sessionID).toBe("ses_succ2")
  })

  test("accepts lineage at exactly the maximum depth of five hops", async () => {
    const rows: Row[] = [
      { id: "ses_s5", handoff: { rotatedFrom: "ses_s4" } },
      { id: "ses_s4", handoff: { rotatedFrom: "ses_s3", rotatedTo: "ses_s5" }, archived: true },
      { id: "ses_s3", handoff: { rotatedFrom: "ses_s2", rotatedTo: "ses_s4" }, archived: true },
      { id: "ses_s2", handoff: { rotatedFrom: "ses_s1", rotatedTo: "ses_s3" }, archived: true },
      { id: "ses_s1", handoff: { rotatedFrom: ALLOWED, rotatedTo: "ses_s2" }, archived: true },
      { id: ALLOWED, handoff: { rotatedTo: "ses_s1" }, archived: true },
    ]
    const h = track(
      await startHarness({
        options: { allowRotationSuccessors: true },
        assignments: [makeAssignment({ id: "wa_deep", coordinatorSessionID: "ses_s5", workerSessionID: "ses_w_deep" })],
        sessions: sessionsOf(rows),
      }),
    )
    const res = JSON.parse((await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_w_deep" })).content)
    expect(res.ok).toBe(true)
    expect(h.prompts[0].sessionID).toBe("ses_s5")
  })

  test("refuses when the option is off, with the enablement hint, and never consults lineage", async () => {
    const h = await startRefusal(successorPair, { options: { allowRotationSuccessors: false } })
    const tool = h.tools.get("worker_report")
    const res = await tool.execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(res.content).toContain(" (or set allowRotationSuccessors to accept a rotation successor)")
    expect(h.getCalls.length).toBe(0)
  })

  test("refuses when the successor lacks rotation metadata", async () => {
    await startRefusal([
      { id: "ses_succ" },
      { id: ALLOWED, handoff: { rotatedTo: "ses_succ" }, archived: true },
    ])
  })

  test("refuses a malformed rotatedFrom value", async () => {
    await startRefusal([
      { id: "ses_succ", handoff: { rotatedFrom: 123 as unknown as string } },
      { id: ALLOWED, handoff: { rotatedTo: "ses_succ" }, archived: true },
    ])
  })

  test("refuses a one-sided pair: rotatedFrom without the matching rotatedTo", async () => {
    await startRefusal([
      { id: "ses_succ", handoff: { rotatedFrom: ALLOWED } },
      { id: ALLOWED, handoff: {}, archived: true },
    ])
  })

  test("refuses when the predecessor is not archived", async () => {
    await startRefusal([
      { id: "ses_succ", handoff: { rotatedFrom: ALLOWED } },
      { id: ALLOWED, handoff: { rotatedTo: "ses_succ" } },
    ])
  })

  test("refuses when the predecessor is neither allowlisted nor an accepted successor", async () => {
    await startRefusal([
      { id: "ses_succ", handoff: { rotatedFrom: "ses_pred" } },
      { id: "ses_pred", handoff: { rotatedTo: "ses_succ" }, archived: true },
    ])
  })

  test("refuses a rotation cycle between two sessions", async () => {
    await startRefusal([
      { id: "ses_succ", handoff: { rotatedFrom: "ses_pred", rotatedTo: "ses_pred" }, archived: true },
      { id: "ses_pred", handoff: { rotatedFrom: "ses_succ", rotatedTo: "ses_succ" }, archived: true },
    ])
  })

  test("refuses when the allowlisted root is a sixth hop away", async () => {
    await startRefusal([
      { id: "ses_s6", handoff: { rotatedFrom: "ses_s5" } },
      { id: "ses_s5", handoff: { rotatedFrom: "ses_s4", rotatedTo: "ses_s6" }, archived: true },
      { id: "ses_s4", handoff: { rotatedFrom: "ses_s3", rotatedTo: "ses_s5" }, archived: true },
      { id: "ses_s3", handoff: { rotatedFrom: "ses_s2", rotatedTo: "ses_s4" }, archived: true },
      { id: "ses_s2", handoff: { rotatedFrom: "ses_s1", rotatedTo: "ses_s3" }, archived: true },
      { id: "ses_s1", handoff: { rotatedFrom: ALLOWED, rotatedTo: "ses_s2" }, archived: true },
      { id: ALLOWED, handoff: { rotatedTo: "ses_s1" }, archived: true },
    ])
  })

  test("refuses when session.get throws", async () => {
    await startRefusal(successorPair, {
      getImpl: async () => {
        throw new Error("session store offline")
      },
    })
  })

  test("refuses when the context has no session.get: lineage never applies", async () => {
    const h = await startRefusal(successorPair, { omitSessionGet: true })
    const res = await h.tools.get("worker_report").execute({ text: REPORT }, { sessionID: "ses_worker" })
    expect(res.content).not.toContain("or set allowRotationSuccessors")
    expect(h.getCalls.length).toBe(0)
  })

  test("the run-end watchdog nudges when the coordinator is an accepted successor", async () => {
    const h = track(
      await startHarness({
        options: { allowRotationSuccessors: true },
        assignments: [makeAssignment({ coordinatorSessionID: "ses_succ", deadlineAt: Date.now() + 70 })],
        sessions: sessionsOf(successorPair),
      }),
    )
    h.stream.push({ type: "session.execution.succeeded", data: { sessionID: "ses_worker" }, durable: { seq: 900 } })
    await sleep(30)
    expect(h.prompts.filter((p) => p.sessionID === "ses_worker").length).toBe(1)
    await sleep(85)
    const alerts = h.prompts.filter((p) => p.metadata?.workerReporting?.reason === "max_nudges_exceeded")
    expect(alerts.length).toBe(1)
    expect(alerts[0].sessionID).toBe("ses_succ")
    const a = readState(h.statePath).assignments.wa_1
    expect(a.nudgesSent).toBe(1)
    expect(a.escalations.map((e) => e.reason)).toEqual(["max_nudges_exceeded"])
  })
})
