/** Serial single-ticket workflow runtime implementing `Executor` and `WorkflowPort`. */
import { stat } from 'node:fs/promises'
import type { Agent, ModelSelection } from '@deepseek-ai/dsh-agent'
import type { SessionId } from '@deepseek-ai/dsh-session'
import {
  latestAssignment,
  liveTicket,
  runningAssignment,
  waitsForPerson,
  type Assignment,
  type Executor,
  type Ticket,
  type TicketInput,
  type Trigger,
} from '../../core/index.ts'
import type { HealthEntry } from '../../infra/health.ts'
import { Later } from '../../app/effects.ts'
import { reportRelay, resultRelay } from '../../app/notices.ts'
import { resolveRoleModel } from '../../app/role-models.ts'
import { advance, begin, type State } from '../../workflow/router.ts'
import { selectExecutor, type Candidate, type Identity } from '../../workflow/selector.ts'
import { cancelled, stopBackground, until } from '../background.ts'
import {
  ASSIGNMENT_CHARS,
  batchLine,
  batchOf,
  capped,
  inputMessage,
  inputResource,
  sourceTrigger,
  triggerMessage,
} from '../dsh.ts'
import {
  Decision,
  ReportArgs,
  WorkflowConflictError,
  WorkflowCorruptError,
  WorkflowError,
  effectivePermission,
  isLivePhase,
  isWorkflowSessionId,
  workflowSessionId,
  type Attempt,
  type HumanDecision,
  type Receipt,
  type Run,
  type RunPhase,
  type StepBinding,
  type StepReport,
  type WorkflowHost,
  type WorkflowPort,
  type WorkflowView,
} from './contracts.ts'

/** Maximum timeout for one `setTimeout` segment (safely below Node's 32-bit signed integer cap). */
const MAX_TIMER_MS = 2_000_000_000
/** Bounded wait for a submitted step session to go idle and stop residual background work. */
const SUBMITTED_WAIT_MS = 30_000
/** Bounded wait for stopping a workflow session during `stop()` or `shutdown()`. */
const SHUTDOWN_STOP_MS = 10_000

const fromPerson = (input?: TicketInput): boolean =>
  input?.kind === 'trigger' ? !!input.human && !input.context : input?.kind === 'text'

/** Optional runtime extensions accepted by `WorkflowExecutor` beyond the minimal `WorkflowHost`. */
export interface WorkflowExecutorOptions {
  readonly health?: HealthEntry
  readonly sourceLink?: (trigger: Trigger, signal?: AbortSignal) => Promise<{ source_url?: string; source_url_read?: string }>
  readonly repliedTo?: (trigger: Trigger) => Trigger | undefined
  readonly now?: () => number
  readonly submittedWaitMs?: number
}

/**
 * Serial single-ticket workflow executor that owns all writes to `workflow_runs` and `workflow_steps`,
 * drives Phase 1 deterministic routing (`begin`/`advance`), manages step DSH sessions, handles human input
 * and review pause points, enforces `max_minutes` deadlines, and integrates cleanly with `Engine` and `Effects`.
 */
export class WorkflowExecutor implements Executor, WorkflowPort {
  private readonly disposers: (() => void)[] = []
  private readonly controllers = new Map<string, AbortController>()
  private readonly timers = new Map<string, ReturnType<typeof setTimeout>>()
  private readonly stopping = new Map<string, Promise<void>>()
  /** Ticket IDs currently in the launch/prompt window before `agent/status=running` arrives. */
  private readonly inflight = new Set<string>()
  /** Session IDs that accepted a step turn and have not yet finished idle + background cleanup. */
  private readonly liveTurns = new Map<string, StepBinding>()
  /** Initial step prompt message IDs observed in `user/message` session events, grouped by `assignmentId` for O(1) cleanup. */
  private readonly consumedPrompts = new Map<string, Set<string>>()
  /** Tracked async event handler tasks awaited during `shutdown()`. */
  private readonly tasks = new Set<Promise<void>>()
  private readonly now: () => number
  private readonly submittedWaitMs: number

  constructor(
    private readonly host: WorkflowHost,
    private readonly options: WorkflowExecutorOptions = {},
  ) {
    this.now = options.now ?? (() => Date.now())
    this.submittedWaitMs = options.submittedWaitMs ?? SUBMITTED_WAIT_MS
    host.effects.handle('workflow', payload => this.drive(payload.ticketId, payload.assignmentId), {
      limit: () => {
        if (host.closing()) return 0
        if (!host.paused()) return 8
        return this.hasUrgentWork() ? 4 : 0
      },
      retry: [2000, 60_000],
    })
  }

  /** Synchronous `Executor.start`: inserts the initial `queued` workflow run once and enqueues its `workflow` effect. */
  start(ticket: Ticket, assignment: Assignment): void {
    const { store } = this.host
    let plan
    try {
      plan = store.workflows.plan(ticket.id)
    } catch (error) {
      if (error instanceof WorkflowCorruptError) {
        // Defer corruption isolation to the async `workflow` effect so Engine's creation/retry transaction completes cleanly.
        this.host.effects.enqueue('workflow', assignment.id, { ticketId: ticket.id, assignmentId: assignment.id })
        return
      }
      throw error
    }
    if (!plan) throw new Error(`Ticket ${ticket.id} has no workflow binding`)
    const existing = store.workflows.get(assignment.id)
    if (!existing) {
      const initial = begin(plan.definition)
      const startedAt = this.now()
      const maxMinutes = plan.definition.definition.limits.max_minutes
      const deadline = maxMinutes !== undefined ? startedAt + maxMinutes * 60_000 : null
      const phase: RunPhase = initial.state.status.kind === 'running'
        ? 'queued'
        : this.phaseOfStatus(initial.state.status)
      const run: Run = {
        ticketId: ticket.id,
        assignmentId: assignment.id,
        plan,
        revision: 0,
        phase,
        state: initial.state,
        startedAt,
        deadline,
        error: null,
      }
      store.workflows.insert(run)
      store.afterCommit(() => { this.armDeadline(ticket.id, assignment.id, deadline) })
    }
    this.host.effects.enqueue('workflow', assignment.id, { ticketId: ticket.id, assignmentId: assignment.id })
  }

  /** Synchronous `Executor.deliver`: only enqueues the `workflow` effect; never synchronously re-enters Engine. */
  deliver(ticket: Ticket, assignment: Assignment): void {
    this.host.effects.enqueue('workflow', assignment.id, { ticketId: ticket.id, assignmentId: assignment.id })
  }

  /** Synchronous `Executor.stop`: cancels pending effects, closes non-terminal runs in-tx, and stops sessions `afterCommit`. */
  stop(ticket: Ticket, assignment: Assignment, reason: string): void {
    const { store } = this.host
    this.host.effects.cancel('workflow', assignment.id)
    let run: Run | undefined
    try { run = store.workflows.get(assignment.id) } catch { run = undefined }
    if (run && isLivePhase(run.phase)) {
      const aborted = advance(run.plan.definition, run.state, { kind: 'abort' })
      const nextState: State = aborted.ok
        ? aborted.state
        : { ...run.state, status: { kind: 'aborted' }, batch: [], received: [] }
      store.workflows.save({ ...run, phase: 'aborted', state: nextState, error: reason || 'stopped' }, run.revision)
    }
    const sessionIds = store.workflows.sessions(assignment.id)
    store.afterCommit(() => {
      this.releaseRun(assignment.id, reason || 'stopped')
      this.trackStop(ticket.id, this.cleanupSessions(sessionIds, reason || 'stopped', false))
    })
  }

  /** Validate and atomically record one step's `report_step` submission without awaiting agent idle in the tool stack. */
  report(binding: StepBinding, args: StepReport, signal: AbortSignal): Receipt {
    if (
      signal.aborted
      || this.host.lifetime.aborted
      || this.host.closing()
      || this.controllers.get(binding.assignmentId)?.signal.aborted
    ) {
      return { accepted: false, reason: 'Step execution was aborted; report was not recorded.' }
    }
    const parsed = ReportArgs.safeParse(args)
    if (!parsed.success) {
      const detail = parsed.error.issues.map(issue => `${issue.path.join('.') || '<root>'}: ${issue.message}`).join('; ')
      return { accepted: false, reason: `Invalid report_step arguments: ${detail}` }
    }
    const clean = parsed.data
    try {
      return this.host.store.atomic((): Receipt => {
        const { store } = this.host
        const ticket = store.tickets.get(binding.ticketId)
        if (!ticket || !liveTicket(ticket)) {
          return { accepted: false, reason: 'Ticket has already ended.' }
        }
        const latest = latestAssignment(ticket)
        if (!latest || latest.id !== binding.assignmentId || latest.state === 'ended') {
          return { accepted: false, reason: `Assignment "${binding.assignmentId}" is no longer active.` }
        }
        const run = store.workflows.get(binding.assignmentId)
        if (!run) {
          return { accepted: false, reason: `Workflow run "${binding.assignmentId}" does not exist.` }
        }
        if (run.deadline !== null && this.now() >= run.deadline) {
          return { accepted: false, reason: 'Workflow run exceeded max_minutes deadline.' }
        }
        if (run.phase !== 'executing') {
          return { accepted: false, reason: `Step "${binding.step}" round ${binding.round} cannot accept report in phase "${run.phase}".` }
        }
        const turn = run.state.batch[0]
        if (!turn || turn.step !== binding.step || turn.round !== binding.round) {
          return {
            accepted: false,
            reason: `Stale step report: active turn is "${turn?.step ?? 'none'}" round ${turn?.round ?? 0}, not "${binding.step}" round ${binding.round}.`,
          }
        }
        const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
        if (!attempt || !attempt.binding || attempt.binding.sessionId !== binding.sessionId) {
          return { accepted: false, reason: `Session "${binding.sessionId}" does not own step "${binding.step}" round ${binding.round}.` }
        }
        if (attempt.output !== null) {
          return { accepted: false, reason: `Step "${binding.step}" round ${binding.round} has already been submitted.` }
        }

        const node = run.plan.definition.nodes.get(turn.step)!
        const { step } = node
        if ('next' in step) {
          if (clean.outcome !== undefined) {
            return {
              accepted: false,
              reason: `Step "${step.id}" uses a single next transition; omit "outcome" (do not pass ${JSON.stringify(clean.outcome)}).`,
            }
          }
        } else {
          const allowed = step.branches.map(branch => branch.label)
          if (clean.outcome === undefined) {
            return {
              accepted: false,
              reason: `Step "${step.id}" requires "outcome"; allowed values: ${allowed.map(label => JSON.stringify(label)).join(', ')}.`,
            }
          }
          if (!node.routes.has(clean.outcome)) {
            return {
              accepted: false,
              reason: `Invalid outcome ${JSON.stringify(clean.outcome)} for step "${step.id}"; allowed values (exact match): ${allowed.map(label => JSON.stringify(label)).join(', ')}.`,
            }
          }
        }

        if (step.output === 'note') {
          if (clean.document !== undefined) {
            return { accepted: false, reason: `Step "${step.id}" declares output="note" and forbids "document".` }
          }
          if (!clean.note || !clean.note.trim()) {
            return { accepted: false, reason: `Step "${step.id}" declares output="note" and requires a non-empty "note".` }
          }
        } else {
          if (!clean.document || !clean.document.trim()) {
            return { accepted: false, reason: `Step "${step.id}" declares output="document" and requires a non-empty Markdown "document".` }
          }
        }

        const nextAttempt: Attempt = { ...attempt, output: clean, updatedAt: this.now() }
        store.workflows.put(nextAttempt)
        store.workflows.save({ ...run, phase: 'submitted', error: null }, run.revision)
        this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: run.ticketId, assignmentId: run.assignmentId })
        return { accepted: true }
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) {
        return { accepted: false, reason: 'Concurrent workflow update detected; report was not recorded.' }
      }
      if (error instanceof WorkflowCorruptError) {
        this.isolateCorrupt(binding.ticketId, binding.assignmentId, error)
        return { accepted: false, reason: `Workflow state corrupted: ${error.message}` }
      }
      throw error
    }
  }

  /** Submit a human decision (`input`, `approve`, `send_back`) for `ticketId`, returning a `Receipt`. */
  decide(ticketId: string, args: HumanDecision): Receipt {
    try {
      this.submitDecision(ticketId, args)
      return { accepted: true }
    } catch (error) {
      if (error instanceof WorkflowError) return { accepted: false, reason: error.message }
      throw error
    }
  }

  /** Management HTTP entrypoint for submitting a human decision; throws `WorkflowError` (400/404/409) on refusal. */
  submitDecision(ticketId: string, raw: unknown): { accepted: true } {
    const args = Decision.parse(raw)
    try {
      return this.host.store.atomic(() => {
        const { store } = this.host
        const ticket = store.tickets.get(ticketId)
        const plan = store.workflows.plan(ticketId)
        if (!ticket || !plan) throw new WorkflowError(404, 'Workflow ticket not found')
        const latest = latestAssignment(ticket)
        const run = store.workflows.get(args.assignment_id)
        if (!run || run.ticketId !== ticketId) {
          if (latest && latest.id !== args.assignment_id) {
            throw new WorkflowError(409, `Assignment "${args.assignment_id}" is not the active assignment`)
          }
          throw new WorkflowError(404, 'Workflow run not found')
        }
        if (!liveTicket(ticket) || !latest || latest.id !== run.assignmentId || latest.state === 'ended') {
          throw new WorkflowError(409, 'Ticket or assignment is no longer active')
        }
        if (run.deadline !== null && this.now() >= run.deadline) {
          throw new WorkflowError(409, 'Workflow run has expired')
        }
        if (run.revision !== args.revision) {
          throw new WorkflowError(409, `Revision conflict: current revision is ${run.revision}, got ${args.revision}`)
        }
        const turn = run.state.batch[0]
        if (!turn || turn.step !== args.step || turn.round !== args.round) {
          throw new WorkflowError(409, `Active turn is ${turn ? `${turn.step}#${turn.round}` : 'none'}, not ${args.step}#${args.round}`)
        }
        const node = run.plan.definition.nodes.get(turn.step)!
        const { step } = node

        if (args.action === 'input') {
          if (run.phase !== 'input') {
            throw new WorkflowError(409, `Cannot submit input while workflow phase is "${run.phase}"`)
          }
          const required = step.input?.required ?? true
          if (required && args.value.trim().length === 0) {
            throw new WorkflowError(400, `Step "${step.id}" requires a non-empty input value`)
          }
          if (args.value.length > 0 && step.input?.choices?.length && !step.input.choices.includes(args.value)) {
            throw new WorkflowError(
              400,
              `Input value ${JSON.stringify(args.value)} must match one of: ${step.input.choices.map(c => JSON.stringify(c)).join(', ')}`,
            )
          }
          if ('next' in step) {
            if (args.outcome !== undefined) {
              throw new WorkflowError(400, `Step "${step.id}" uses next and must omit outcome`)
            }
          } else {
            const allowed = step.branches.map(branch => branch.label)
            if (args.outcome === undefined || !node.routes.has(args.outcome)) {
              throw new WorkflowError(
                400,
                `Step "${step.id}" requires a valid outcome: ${allowed.map(label => JSON.stringify(label)).join(', ')}`,
              )
            }
          }
          const output: StepReport | null = args.value.trim().length > 0
            ? (step.output === 'document'
              ? { document: args.value, ...(args.outcome !== undefined ? { outcome: args.outcome } : {}) }
              : { note: args.value, ...(args.outcome !== undefined ? { outcome: args.outcome } : {}) })
            : null
          const nextAttempt: Attempt = {
            assignmentId: run.assignmentId,
            step: turn.step,
            round: turn.round,
            binding: null,
            output,
            decision: args,
            review: 'none',
            routed: false,
            updatedAt: this.now(),
          }
          this.settleRound(ticket, run, nextAttempt, args.outcome)
          return { accepted: true as const }
        }

        if (run.phase !== 'review') {
          throw new WorkflowError(409, `Cannot ${args.action} while workflow phase is "${run.phase}"`)
        }
        const attempt = store.workflows.attempt(run.assignmentId, turn.round)
        if (!attempt || !attempt.output || attempt.review !== 'pending') {
          throw new WorkflowError(409, `Step "${turn.step}" round ${turn.round} is not awaiting review`)
        }
        if (args.action === 'approve') {
          const nextAttempt: Attempt = { ...attempt, decision: args, review: 'approved', updatedAt: this.now() }
          this.settleRound(ticket, run, nextAttempt, attempt.output.outcome)
          return { accepted: true as const }
        }
        const backRoute = node.routes.get(args.outcome)
        if (backRoute?.kind !== 'back') {
          const allowedBacks = [...node.routes].filter(([, route]) => route.kind === 'back').map(([label]) => label!)
          throw new WorkflowError(
            400,
            allowedBacks.length
              ? `Outcome ${JSON.stringify(args.outcome)} is not a back branch; allowed back outcomes: ${allowedBacks.map(b => JSON.stringify(b)).join(', ')}`
              : `Step "${turn.step}" has no back branch to send back to`,
          )
        }
        const nextAttempt: Attempt = { ...attempt, decision: args, review: 'sent_back', updatedAt: this.now() }
        this.settleRound(ticket, run, nextAttempt, args.outcome)
        return { accepted: true as const }
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) {
        throw new WorkflowError(409, error.message)
      }
      throw error
    }
  }

  /** Build the read-only `WorkflowView` for `GET tickets/:id/workflow`. */
  view(ticketId: string): WorkflowView {
    const { store } = this.host
    const ticket = store.tickets.get(ticketId)
    const plan = store.workflows.plan(ticketId)
    if (!ticket || !plan) throw new WorkflowError(404, 'Workflow ticket not found')
    const assignmentId = latestAssignment(ticket)?.id ?? store.workflows.latestAssignmentId(ticketId)
    const run = assignmentId ? store.workflows.get(assignmentId) : undefined
    if (!run) throw new WorkflowError(404, 'Workflow run not found')

    const turn = run.state.batch[0]
    let current: WorkflowView['current'] = null
    let currentAttempt: Attempt | undefined
    if (turn) {
      const node = run.plan.definition.nodes.get(turn.step)!
      const { step } = node
      currentAttempt = store.workflows.attempt(run.assignmentId, turn.round)
      current = {
        step: turn.step,
        round: turn.round,
        prompt: step.prompt,
        choices: step.input?.choices ? [...step.input.choices] : [],
        required: step.input?.required ?? true,
        outcomes: 'branches' in step ? step.branches.map(branch => branch.label) : [],
        back: [...node.routes].filter(([, route]) => route.kind === 'back').map(([label]) => label!),
        output: currentAttempt?.output ?? null,
        session_id: currentAttempt?.binding?.sessionId ?? null,
      }
    }
    const lastOutput = store.workflows.latestRoutedAttempt(run.assignmentId)?.output
      ?? (run.phase === 'blocked' ? currentAttempt?.output ?? null : null)
    return {
      lastOutput,
      assignment_id: run.assignmentId,
      workflow_id: run.plan.id,
      phase: run.phase,
      revision: run.revision,
      current,
      error: run.error,
    }
  }

  /** Subscribe to DSH agent and session events for `wf-*` step sessions. */
  install(): void {
    const ctx = this.host.context
    this.disposers.push(ctx.on('agent/disposed', ({ agent }) => {
      if (isWorkflowSessionId(agent.id)) this.liveTurns.delete(agent.id)
    }))
    this.disposers.push(ctx.on('agent/status', ({ agent, status }) => {
      if (!isWorkflowSessionId(agent.id) || this.host.closing()) return
      const binding = this.safeSessionBinding(agent.id)
      if (!binding) {
        if (status !== 'running') this.liveTurns.delete(agent.id)
        return
      }
      if (status === 'running') {
        this.liveTurns.set(agent.id, binding)
        return
      }
      if (status !== 'idle') return
      this.liveTurns.delete(agent.id)
      if (cancelled.delete(agent)) return
      void this.trackTask(this.onStepIdle(binding, agent))
    }))
    this.disposers.push(ctx.on('session/event', (session, event) => {
      if (event.type !== 'user/message' || !isWorkflowSessionId(session.id) || this.host.closing()) return
      if (event.data.source.kind !== 'dsh-superagent') return
      const binding = this.safeSessionBinding(session.id)
      if (!binding) return
      const message = event.data
      let seen = this.consumedPrompts.get(binding.assignmentId)
      if (!seen) {
        seen = new Set()
        this.consumedPrompts.set(binding.assignmentId, seen)
      }
      seen.add(`${session.id}:${message.id}`)
      void this.trackTask(Promise.resolve().then(() => {
        const read = this.host.store.tickets.get(binding.ticketId)?.inputs
          .filter(input => input.kind === 'trigger' && !input.readAt && this.host.sessions.promptedId(input.id) === message.id)
          .map(input => input.id) ?? []
        if (read.length) this.host.engine.inputsRead(binding.ticketId, read)
      }))
    }))
    this.disposers.push(ctx.on('agent/error', ({ agent, error }) => {
      if (!isWorkflowSessionId(agent.id) || this.host.closing()) return
      const binding = this.safeSessionBinding(agent.id)
      if (!binding) return
      this.liveTurns.delete(agent.id)
      void this.trackTask(Promise.resolve().then(() => { this.onStepError(binding, error) }))
    }))
  }

  /** Reconcile persisted workflow runs on startup without re-running already-submitted steps or blind-retrying crashed turns. */
  async resume(): Promise<void> {
    const { store } = this.host
    const liveKeys = store.workflows.liveRunKeys()
    const seenAssignments = new Set<string>()
    for (const { ticketId, assignmentId } of liveKeys) {
      seenAssignments.add(assignmentId)
      let run: Run | undefined
      try {
        run = store.workflows.get(assignmentId)
      } catch (error) {
        if (error instanceof WorkflowCorruptError) {
          this.isolateCorrupt(ticketId, assignmentId, error)
          continue
        }
        throw error
      }
      if (!run) continue
      const ticket = store.tickets.get(ticketId)
      const latest = ticket && latestAssignment(ticket)
      if (!ticket || !liveTicket(ticket) || !latest || latest.id !== assignmentId || latest.state === 'ended') {
        const sessions = store.workflows.sessions(assignmentId)
        await this.cleanupSessions(sessions, 'Workflow assignment is no longer active', false)
        store.atomic(() => {
          this.host.effects.cancel('workflow', assignmentId)
          const fresh = store.workflows.get(assignmentId)
          if (fresh && isLivePhase(fresh.phase)) {
            const aborted = advance(fresh.plan.definition, fresh.state, { kind: 'abort' })
            const nextState = aborted.ok ? aborted.state : { ...fresh.state, status: { kind: 'aborted' as const }, batch: [], received: [] }
            store.workflows.save({ ...fresh, phase: 'aborted', state: nextState, error: 'Stale run cleaned on resume' }, fresh.revision)
          }
        })
        continue
      }
      if (run.deadline !== null && this.now() >= run.deadline) {
        await this.expireRun(ticketId, assignmentId)
        continue
      }
      this.armDeadline(ticketId, assignmentId, run.deadline)

      if (run.phase === 'queued') {
        this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
      } else if (run.phase === 'submitted') {
        // Submitted steps only clean up residual sessions and settle; never re-run the step.
        const turn = run.state.batch[0]
        const attempt = turn ? store.workflows.attempt(assignmentId, turn.round) : undefined
        if (attempt?.binding) {
          await this.cleanupSessions([attempt.binding.sessionId], 'Workflow resumed after submission', false)
        }
        this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
      } else if (run.phase === 'executing') {
        const turn = run.state.batch[0]
        const attempt = turn ? store.workflows.attempt(assignmentId, turn.round) : undefined
        if (attempt?.binding) {
          await this.cleanupSessions([attempt.binding.sessionId], 'dsh-superagent restarted', false)
        }
        if (attempt?.output) {
          this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
        } else {
          const reason = `Workflow step "${turn?.step ?? 'unknown'}" (round ${turn?.round ?? 0}) was interrupted during execution; inspect the workspace and external changes, then retry explicitly.`
          this.failRun(ticketId, assignmentId, run.revision, reason)
        }
      }
      // `input` and `review` remain paused with their original question and deadline timer.
    }

    // Re-queue open bound tickets with a pending latest assignment that has no run row yet.
    for (const ticket of store.tickets.open().sort((a, b) => a.createdAt.localeCompare(b.createdAt))) {
      if (!store.workflows.isBound(ticket.id)) continue
      const latest = latestAssignment(ticket)
      if (!latest || seenAssignments.has(latest.id)) continue
      let plan
      try { plan = store.workflows.plan(ticket.id) }
      catch (error) {
        if (error instanceof WorkflowCorruptError) {
          this.isolateCorrupt(ticket.id, latest.id, error)
          continue
        }
        throw error
      }
      if (!plan) continue
      if (latest.state === 'pending' && !waitsForPerson(ticket)) {
        let existing: Run | undefined
        try { existing = store.workflows.get(latest.id) }
        catch (error) {
          if (error instanceof WorkflowCorruptError) {
            this.isolateCorrupt(ticket.id, latest.id, error)
            continue
          }
          throw error
        }
        if (!existing) store.atomic(() => { this.start(ticket, latest) })
      }
    }

    // Drop stale `workflow` effect rows whose assignment is no longer live.
    const queuedEffects = store.db.prepare("SELECT key FROM effect WHERE kind = 'workflow'").all().map(row => String(row.key))
    for (const assignmentId of queuedEffects) {
      let run: Run | undefined
      try { run = store.workflows.get(assignmentId) } catch { run = undefined }
      const ticket = run ? store.tickets.get(run.ticketId) : undefined
      const latest = ticket && latestAssignment(ticket)
      if (!run || !isLivePhase(run.phase) || !ticket || !liveTicket(ticket) || latest?.id !== assignmentId) {
        this.host.effects.cancel('workflow', assignmentId)
      }
    }
  }

  /** Gracefully stop loaded `wf-*` sessions on host exit without turning committed runs into business aborts. */
  async shutdown(): Promise<void> {
    for (const timer of this.timers.values()) clearTimeout(timer)
    this.timers.clear()
    for (const controller of this.controllers.values()) controller.abort(new Error('dsh-superagent stopped'))
    this.controllers.clear()
    const sessionIds = this.host.store.workflows.allSessions()
    const stopAll = async () => {
      await Promise.allSettled(sessionIds.map(async id => {
        const agent = this.host.context.agents.get(id as SessionId)
        if (agent) agent.cancel({ kind: 'user' }, { keepInbox: true })
        await stopBackground(this.host.context, id, 'dsh-superagent stopped', true).catch(() => {})
        if (agent) await until(agent.whenIdle(), undefined, SHUTDOWN_STOP_MS)
      }))
      await Promise.allSettled([...this.tasks, ...this.stopping.values()])
    }
    await until(stopAll(), undefined, SHUTDOWN_STOP_MS)
    this.inflight.clear()
    this.liveTurns.clear()
    this.consumedPrompts.clear()
  }

  /** Unsubscribe event listeners and clear in-memory timers. */
  dispose(): void {
    for (const dispose of this.disposers.splice(0)) dispose()
    for (const timer of this.timers.values()) clearTimeout(timer)
    this.timers.clear()
    this.controllers.clear()
    this.consumedPrompts.clear()
  }

  /** Distinct ticket IDs currently occupying a worker slot in `WorkflowExecutor` (input/review waits hold none). */
  runningIds(): string[] {
    const ids = new Set<string>(this.inflight)
    for (const [sessionId, binding] of this.liveTurns) {
      const agent = this.host.context.agents.get(sessionId as SessionId)
      if (agent?.status === 'running') ids.add(binding.ticketId)
      else if (!agent) this.liveTurns.delete(sessionId)
    }
    for (const ticket of this.host.store.tickets.open()) {
      const running = runningAssignment(ticket)
      if (!running) continue
      const sessionId = this.host.store.workflows.latestSessionForAssignment(running.id)
      if (sessionId && this.host.context.agents.get(sessionId as SessionId)?.status === 'running') {
        ids.add(ticket.id)
      }
    }
    return [...ids]
  }

  private hasUrgentWork(): boolean {
    const now = this.now()
    const row = this.host.store.db.prepare(`
      SELECT 1 FROM workflow_runs
      WHERE phase = 'submitted'
         OR (phase IN ('queued','executing','input','review') AND deadline IS NOT NULL AND deadline <= ?)
      LIMIT 1
    `).get(now)
    return row !== undefined
  }

  private async drive(ticketId: string, assignmentId: string): Promise<void> {
    if (this.host.closing()) return
    const { store } = this.host
    const ticket = store.tickets.get(ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || !latest || latest.id !== assignmentId || latest.state === 'ended') return

    let run: Run | undefined
    try {
      run = store.workflows.get(assignmentId)
      if (!run && store.workflows.isBound(ticketId)) {
        // Validate the bound plan so a corrupted `workflow_bindings.plan` isolates cleanly here.
        store.workflows.plan(ticketId)
      }
    } catch (error) {
      if (error instanceof WorkflowCorruptError) {
        this.isolateCorrupt(ticketId, assignmentId, error)
        return
      }
      throw error
    }
    if (!run) return

    if (isLivePhase(run.phase) && run.deadline !== null && this.now() >= run.deadline) {
      await this.expireRun(ticketId, assignmentId)
      return
    }

    if (run.phase === 'queued') {
      if (this.host.paused()) throw new Later('Processing is paused')
      await this.driveQueued(ticket, latest, run)
      return
    }
    if (run.phase === 'executing') {
      if (!ticket.undelivered.length) return
      if (this.host.paused()) throw new Later('Processing is paused')
      await this.deliverPending(ticketId, assignmentId)
      return
    }
    if (run.phase === 'submitted') {
      await this.settleSubmitted(ticketId, assignmentId)
      return
    }
    if (run.phase === 'input' || run.phase === 'review') {
      this.armDeadline(ticketId, assignmentId, run.deadline)
      return
    }
    // Terminal blocked/failed/limited/expired runs do not re-run on ordinary follow-ups; refresh the report if human input lifted waitsForPerson.
    if (
      (run.phase === 'blocked' || run.phase === 'failed' || run.phase === 'limited' || run.phase === 'expired')
      && runningAssignment(ticket)?.id === assignmentId
      && !waitsForPerson(ticket)
    ) {
      const state = run.phase === 'failed' ? 'failed' as const : 'blocked' as const
      const summary = run.error ?? `Workflow ${run.phase}; explicit retry is required.`
      store.atomic(() => {
        const fresh = store.tickets.get(ticketId)
        if (fresh && liveTicket(fresh) && runningAssignment(fresh)?.id === assignmentId && !waitsForPerson(fresh)) {
          this.host.engine.report(ticketId, { state, summary })
        }
      })
    }
  }

  private async driveQueued(initialTicket: Ticket, initialAssignment: Assignment, initialRun: Run): Promise<void> {
    const { store } = this.host
    const { ticketId, assignmentId } = initialRun
    if (initialAssignment.state === 'pending') {
      store.atomic(() => {
        const current = store.tickets.get(ticketId)
        const active = current && latestAssignment(current)
        if (current && liveTicket(current) && active?.id === assignmentId && active.state === 'pending') {
          this.host.engine.assignmentStarted(ticketId, assignmentId)
        }
      })
    }
    const turn = initialRun.state.batch[0]
    if (!turn) return
    const node = initialRun.plan.definition.nodes.get(turn.step)!
    const { step } = node

    // Input step: never prepare workspace, never create DSH session, never reserve a worker slot.
    if (step.mode === 'input') {
      store.atomic(() => {
        const ticket = store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        const run = store.workflows.get(assignmentId)
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !run || run.phase !== 'queued') return
        if (run.deadline !== null && this.now() >= run.deadline) return
        const activeTurn = run.state.batch[0]
        if (!activeTurn || activeTurn.step !== turn.step || activeTurn.round !== turn.round) return
        const attempt: Attempt = {
          assignmentId,
          step: turn.step,
          round: turn.round,
          binding: null,
          output: null,
          decision: null,
          review: 'none',
          routed: false,
          updatedAt: this.now(),
        }
        store.workflows.put(attempt)
        store.workflows.save({ ...run, phase: 'input', error: null }, run.revision)
        const question = this.formatInputQuestion(step)
        const summary = `Workflow step "${step.name}" (${step.id}, round ${turn.round}) awaits human input.`
        const updated = this.host.engine.report(ticketId, { state: 'waiting', summary, question })
        this.host.engine.turnEnded(ticketId, assignmentId)
        this.relayReport(updated, `wf:${assignmentId}:${turn.round}:input`, { state: 'waiting', summary, question })
      })
      return
    }

    // Wait for any previous stop cleanup on this ticket before touching the directory or reserving a slot.
    await this.waitStopping(ticketId)
    if (this.host.closing()) return
    if (this.host.paused()) throw new Later('Processing is paused')

    this.host.slots.reserve(ticketId, 'launch')
    this.inflight.add(ticketId)
    let keptInflight = false
    try {
      const signal = this.signalFor(assignmentId)
      const checkLive = () => {
        if (this.host.closing()) throw new Error('dsh-superagent is stopping')
        if (this.host.paused()) throw new Later('Processing is paused')
        signal.throwIfAborted()
        const t = store.tickets.get(ticketId)
        const a = t && latestAssignment(t)
        const r = store.workflows.get(assignmentId)
        if (!t || !liveTicket(t) || a?.id !== assignmentId || a.state === 'ended' || !r) return undefined
        if (r.deadline !== null && this.now() >= r.deadline) return undefined
        return { ticket: t, run: r }
      }
      const before = checkLive()
      if (!before || before.run.phase !== 'queued') return

      // Resolve configured candidates to canonical identities before running selectExecutor.
      const identities = new Map<number, Identity>()
      for (const [, report] of before.run.state.completed) {
        const prev = store.workflows.attempt(assignmentId, report.round)
        if (prev?.binding) identities.set(report.round, prev.binding.identity)
      }
      const resolvedCandidates: { candidate: Candidate; selection: ModelSelection }[] = []
      for (const item of before.run.plan.candidates) {
        signal.throwIfAborted()
        const resolved = await until(resolveRoleModel(this.host.context, item.route), signal)
        signal.throwIfAborted()
        if (resolved === false) return
        const selection = resolved
        resolvedCandidates.push({
          candidate: {
            agent: item.agent,
            route: {
              provider: selection.provider,
              model: selection.model,
              ...(selection.reasoningEffort ? { reasoningEffort: selection.reasoningEffort } : {}),
            },
            hints: item.hints,
          },
          selection,
        })
      }
      if (!checkLive()) return
      const picked = selectExecutor(step, before.run.state.completed, identities, resolvedCandidates.map(entry => entry.candidate))
      if (!picked.ok) {
        const reason = picked.reason === 'missing_review'
          ? `Workflow step "${step.id}" cannot run: review_of target "${picked.step}" has no completed executor identity.`
          : picked.reason === 'no_independent_candidate'
            ? `Workflow step "${step.id}" has no independent model candidate distinct from review_of [${step.options?.review_of?.join(', ') ?? ''}].`
            : `Workflow step "${step.id}" has no configured model candidates.`
        this.blockRun(ticketId, assignmentId, before.run.revision, reason)
        return
      }
      const resolvedSelection = resolvedCandidates.find(entry => entry.candidate === picked.candidate)!.selection

      const workspace = before.ticket.execution?.directory ?? ''
      if (!await stat(workspace).then(() => true, () => false)) {
        await this.host.prepareDirectory(before.ticket, signal)
      }
      const afterPrepare = checkLive()
      if (!afterPrepare || afterPrepare.run.phase !== 'queued') return

      const sessionId = workflowSessionId(assignmentId, turn.step, turn.round)
      const permission = effectivePermission(afterPrepare.run.plan.cap, step)
      const binding: StepBinding = {
        ticketId,
        assignmentId,
        step: turn.step,
        round: turn.round,
        sessionId,
        identity: { agent: 'dsh', route: picked.candidate.route },
        permission,
      }

      // Persist binding BEFORE resolve/create so `agent/created`, preset repair, and decorate find it by session_id.
      let expectedRevision = afterPrepare.run.revision
      const persisted = store.atomic(() => {
        const t = store.tickets.get(ticketId)
        const a = t && latestAssignment(t)
        const r = store.workflows.get(assignmentId)
        if (!t || !liveTicket(t) || a?.id !== assignmentId || !r || r.phase !== 'queued') return false
        if (r.deadline !== null && this.now() >= r.deadline) return false
        const activeTurn = r.state.batch[0]
        if (!activeTurn || activeTurn.step !== turn.step || activeTurn.round !== turn.round) return false
        store.workflows.put({
          assignmentId,
          step: turn.step,
          round: turn.round,
          binding,
          output: null,
          decision: null,
          review: 'none',
          routed: false,
          updatedAt: this.now(),
        })
        expectedRevision = r.revision
        return true
      })
      if (!persisted) return

      await this.host.sessions.ensure(sessionId, workspace, `${afterPrepare.ticket.title} [${step.name}]`, 'worker', {
        binding,
        resolvedModel: resolvedSelection,
      })

      const beforePrompt = checkLive()
      if (!beforePrompt || beforePrompt.run.phase !== 'queued') return

      const taskMessage = await this.buildStepMessage(beforePrompt.ticket, beforePrompt.run, turn.step, turn.round, signal)
      const readyToSend = checkLive()
      if (!readyToSend || readyToSend.run.phase !== 'queued') return

      // Transition run to `executing` immediately before prompting; authorize re-checks live ownership right before send.
      let executingRevision = readyToSend.run.revision
      const moved = store.atomic(() => {
        const t = store.tickets.get(ticketId)
        const a = t && latestAssignment(t)
        const r = store.workflows.get(assignmentId)
        if (!t || !liveTicket(t) || a?.id !== assignmentId || !r || r.phase !== 'queued') return false
        if (r.deadline !== null && this.now() >= r.deadline) return false
        store.workflows.save({ ...r, phase: 'executing', error: null }, r.revision)
        executingRevision = r.revision + 1
        return true
      })
      if (!moved) return

      let accepted = false
      const requestId = `wf:${assignmentId}:${turn.round}`
      try {
        await this.host.sessions.prompt(
          sessionId,
          requestId,
          taskMessage,
          'queue',
          () => {
            if (this.host.closing()) throw new Error('dsh-superagent is stopping')
            if (this.host.paused()) throw new Later('Processing is paused')
            signal.throwIfAborted()
            const t = store.tickets.get(ticketId)
            const a = t && latestAssignment(t)
            const r = store.workflows.get(assignmentId)
            if (!t || !liveTicket(t) || a?.id !== assignmentId || !r || r.phase !== 'executing') {
              throw new Error('Workflow step authorization changed before delivery')
            }
            if (r.deadline !== null && this.now() >= r.deadline) {
              throw new Error('Workflow run expired before delivery')
            }
          },
          () => {
            accepted = true
            this.liveTurns.set(sessionId, binding)
          },
          signal,
        )
      } catch (error) {
        if (accepted) {
          // Do not treat a post-accept flush failure as unsent; the turn is already executing.
          keptInflight = true
          if (this.host.closing()) throw error
          return
        }
        // Revert to `queued` on pause/shutdown so resume retries cleanly without duplicate execution.
        if (this.host.closing() || error instanceof Later) {
          store.atomic(() => {
            const r = store.workflows.get(assignmentId)
            if (r && r.phase === 'executing' && r.revision === executingRevision) {
              store.workflows.save({ ...r, phase: 'queued', error: null }, r.revision)
            }
          })
          throw error
        }
        if (signal.aborted) return
        this.failRun(ticketId, assignmentId, executingRevision, `Failed to prompt step "${step.id}": ${error instanceof Error ? error.message : String(error)}`)
        return
      }

      keptInflight = true
      // Deliver any inputs that accumulated while queued/input/review now that the step is executing.
      const latestTicket = store.tickets.get(ticketId)
      if (latestTicket?.undelivered.length) {
        this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
      }
    } catch (error) {
      if (this.host.closing() || error instanceof Later) throw error
      const signal = this.controllers.get(assignmentId)?.signal
      if (signal?.aborted) return
      const current = store.workflows.get(assignmentId)
      if (current && isLivePhase(current.phase)) {
        const message = error instanceof Error ? error.message : String(error)
        if (/Workflow step model mismatch/.test(message)) {
          this.blockRun(ticketId, assignmentId, current.revision, message)
        } else {
          this.failRun(ticketId, assignmentId, current.revision, message)
        }
      }
    } finally {
      if (!keptInflight) this.inflight.delete(ticketId)
      else queueMicrotask(() => { this.inflight.delete(ticketId) })
      this.host.slots.free(ticketId)
    }
  }

  private async deliverPending(ticketId: string, assignmentId: string): Promise<void> {
    await this.waitStopping(ticketId)
    const { store } = this.host
    let woken = false
    try {
      for (;;) {
        if (this.host.closing()) return
        if (this.host.paused()) throw new Later('Processing is paused')
        const ticket = store.tickets.get(ticketId)
        const assignment = ticket && liveTicket(ticket) ? runningAssignment(ticket) : undefined
        const run = store.workflows.get(assignmentId)
        const inputId = ticket?.undelivered[0]
        if (!ticket || !assignment || assignment.id !== assignmentId || !run || run.phase !== 'executing' || inputId === undefined) return
        if (run.deadline !== null && this.now() >= run.deadline) {
          await this.expireRun(ticketId, assignmentId)
          return
        }
        const turn = run.state.batch[0]
        const attempt = turn ? store.workflows.attempt(assignmentId, turn.round) : undefined
        if (!turn || !attempt?.binding || attempt.output !== null) return
        const { binding } = attempt

        if (!woken && !this.runningIds().includes(ticketId)) {
          const person = ticket.undelivered.some(id => fromPerson(ticket.inputs.find(item => item.id === id)))
          this.host.slots.reserve(ticketId, person ? 'person' : 'wake')
          woken = true
        }

        const input = ticket.inputs.find(item => item.id === inputId)
        const signal = this.signalFor(assignmentId)
        try {
          if (!this.host.context.agents.get(binding.sessionId as SessionId)) {
            const node = run.plan.definition.nodes.get(turn.step)!
            await this.host.sessions.ensure(
              binding.sessionId,
              ticket.execution?.directory ?? '',
              `${ticket.title} [${node.step.name}]`,
              'worker',
              { binding },
            )
          }
          if (input) {
            const authorize = () => {
              if (this.host.closing()) throw new Error('dsh-superagent is stopping')
              if (this.host.paused()) throw new Later('Processing is paused')
              signal.throwIfAborted()
              const current = store.tickets.get(ticketId)
              const active = current && liveTicket(current) ? runningAssignment(current) : undefined
              const r = store.workflows.get(assignmentId)
              const att = r ? store.workflows.attempt(assignmentId, turn.round) : undefined
              if (!current || active?.id !== assignmentId || !r || r.phase !== 'executing' || att?.output !== null) {
                throw new Error('Workflow step is no longer accepting inputs')
              }
              if (this.stopping.has(ticketId)) throw new Later('Workflow session cleanup is in progress')
            }
            authorize()
            const trigger = input.kind === 'trigger' ? await this.triggerCard(ticket, input.triggerId, input.note, signal) : undefined
            const message = inputMessage(input, trigger)
            if (message !== undefined) {
              const text = message.length > ASSIGNMENT_CHARS
                ? JSON.stringify(capped(message, ASSIGNMENT_CHARS, inputResource(ticket.id, input.id)))
                : message
              await this.host.sessions.prompt(binding.sessionId, input.id, text, 'steer', authorize, undefined, signal)
            }
          }
        } catch (error) {
          if (this.host.closing() || error instanceof Later) throw error
          if (signal.aborted) return
          const current = store.tickets.get(ticketId)
          const r = store.workflows.get(assignmentId)
          const att = r ? store.workflows.attempt(assignmentId, turn.round) : undefined
          if (!current || !liveTicket(current) || runningAssignment(current)?.id !== assignmentId || !r || r.phase !== 'executing' || att?.output !== null) {
            return
          }
          this.host.engine.deliveryFailed(ticketId, assignmentId, String(error))
          throw error
        }

        this.host.engine.inputsDelivered(ticketId, assignmentId, [inputId])
        // If the `user/message` event arrived before `inputsDelivered` committed, record it as read from session history.
        if (input?.kind === 'trigger') {
          const agent = this.host.context.agents.get(binding.sessionId as SessionId)
          const msgId = this.host.sessions.promptedId(inputId)
          const alreadyInHistory = agent?.session.snapshotEvents()
            .some(event => event.type === 'user/message' && event.data.id === msgId)
          if (alreadyInHistory) {
            const refreshed = store.tickets.get(ticketId)?.inputs.find(item => item.id === inputId)
            if (refreshed?.kind === 'trigger' && !refreshed.readAt) {
              this.host.engine.inputsRead(ticketId, [inputId])
            }
          }
        }
      }
    } finally {
      if (woken) this.host.slots.free(ticketId)
    }
  }

  private async settleSubmitted(ticketId: string, assignmentId: string): Promise<void> {
    const { store } = this.host
    const run = store.workflows.get(assignmentId)
    if (!run || run.phase !== 'submitted') return
    const turn = run.state.batch[0]
    if (!turn) return
    const attempt = store.workflows.attempt(assignmentId, turn.round)
    if (!attempt || !attempt.output) {
      this.isolateCorrupt(ticketId, assignmentId, new WorkflowCorruptError(`Submitted step ${turn.step}#${turn.round} is missing output`))
      return
    }
    const signal = this.signalFor(assignmentId)

    // Wait (bounded) for the submitted session to become idle and stop any background work before advancing.
    if (attempt.binding) {
      const sessionId = attempt.binding.sessionId
      const agent = this.host.context.agents.get(sessionId as SessionId)
      if (agent && agent.status !== 'idle') {
        const settled = await until(agent.whenIdle(), AbortSignal.any([this.host.lifetime, signal]), this.submittedWaitMs)
        if (this.host.closing()) throw new Later('dsh-superagent is stopping')
        if (signal.aborted) return
        if (settled === false) {
          agent.cancel({ kind: 'user' }, { keepInbox: false })
          await stopBackground(this.host.context, sessionId, 'Submitted step timed out waiting for idle', false).catch(() => {})
          this.liveTurns.delete(sessionId)
          this.failRun(
            ticketId,
            assignmentId,
            run.revision,
            `Submitted step "${turn.step}" (round ${turn.round}) did not become idle within ${this.submittedWaitMs}ms; inspect residual background tasks before retrying.`,
          )
          return
        }
      }
      const bgStopped = await until(
        stopBackground(this.host.context, sessionId, 'Workflow step submitted', false).then(() => true, () => true),
        AbortSignal.any([this.host.lifetime, signal]),
        this.submittedWaitMs,
      )
      if (this.host.closing()) throw new Later('dsh-superagent is stopping')
      if (signal.aborted) return
      if (bgStopped === false) {
        this.liveTurns.delete(sessionId)
        this.failRun(
          ticketId,
          assignmentId,
          run.revision,
          `Submitted step "${turn.step}" (round ${turn.round}) timed out stopping residual background tasks; inspect workspace before retrying.`,
        )
        return
      }
      this.liveTurns.delete(sessionId)
    }

    // Re-read atomically and either pause for human review or settle the auto step once.
    try {
      store.atomic(() => {
        const ticket = store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        const freshRun = store.workflows.get(assignmentId)
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !freshRun || freshRun.phase !== 'submitted') return
        if (freshRun.deadline !== null && this.now() >= freshRun.deadline) return
        const activeTurn = freshRun.state.batch[0]
        if (!activeTurn || activeTurn.step !== turn.step || activeTurn.round !== turn.round) return
        const freshAttempt = store.workflows.attempt(assignmentId, activeTurn.round)
        if (!freshAttempt || !freshAttempt.output) return
        const node = freshRun.plan.definition.nodes.get(activeTurn.step)!

        if (node.step.mode === 'review') {
          store.workflows.put({ ...freshAttempt, review: 'pending', updatedAt: this.now() })
          store.workflows.save({ ...freshRun, phase: 'review', error: null }, freshRun.revision)
          const question = this.formatReviewQuestion(node.step, freshAttempt.output, node.routes)
          const summary = `Workflow step "${node.step.name}" (${node.step.id}, round ${activeTurn.round}) awaits human review.`
          const updated = this.host.engine.report(ticketId, { state: 'waiting', summary, question })
          this.host.engine.turnEnded(ticketId, assignmentId)
          this.relayReport(updated, `wf:${assignmentId}:${activeTurn.round}:review`, { state: 'waiting', summary, question })
          return
        }

        this.settleRound(ticket, freshRun, freshAttempt, freshAttempt.output.outcome)
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) return
      throw error
    }
  }

  /**
   * Single deterministic settlement entrypoint (must run inside `store.atomic`):
   * calls Phase 1 `advance`, enforces the unhandled-human-request guard before terminal `done`,
   * commits `attempt.routed=true` and next `Run` state, then emits Engine reports and next effects.
   */
  private settleRound(ticket: Ticket, run: Run, attempt: Attempt, outcome: string | undefined): void {
    const { store } = this.host
    const turn = run.state.batch[0]
    if (!turn) throw new WorkflowError(409, 'Workflow has no active turn to settle')
    const transition = advance(run.plan.definition, run.state, {
      kind: 'reported',
      report: outcome === undefined ? { step: turn.step, round: turn.round } : { step: turn.step, round: turn.round, label: outcome },
    })
    if (!transition.ok) {
      throw new WorkflowError(400, `Workflow router refused transition for "${turn.step}"#${turn.round}: ${transition.reason}`)
    }

    const hasUnhandledHuman = ticket.undelivered.some(id => fromPerson(ticket.inputs.find(item => item.id === id)))
    if (transition.state.status.kind === 'done' && hasUnhandledHuman) {
      // Do not silently complete the ticket when new human request(s) arrived that no model step saw.
      store.workflows.put({ ...attempt, routed: false, updatedAt: this.now() })
      const reason = 'Workflow reached completion while unhandled human message(s) are pending; review the message(s) and retry explicitly.'
      store.workflows.save({ ...run, phase: 'blocked', state: run.state, error: reason }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary: reason, question: null })
      this.host.sessions.relay(
        `wf:${run.assignmentId}:${turn.round}:unhandled-human`,
        resultRelay(updated, 'blocked', reason).text,
      )
      store.afterCommit(() => { this.releaseRun(run.assignmentId) })
      return
    }

    store.workflows.put({ ...attempt, routed: true, updatedAt: this.now() })
    const nextStatus = transition.state.status

    if (nextStatus.kind === 'running') {
      const nextTurn = transition.start[0]
      if (!nextTurn || transition.start.length !== 1) {
        throw new WorkflowCorruptError(`Serial workflow expected 1 next turn, got ${transition.start.length}`)
      }
      store.workflows.save({ ...run, phase: 'queued', state: transition.state, error: null }, run.revision)
      if (ticket.attention || run.phase === 'input' || run.phase === 'review') {
        const progress = `Step "${turn.step}" (round ${turn.round}) settled; next step "${nextTurn.step}" (round ${nextTurn.round}).`
        this.host.engine.report(ticket.id, { state: 'progress', summary: progress, question: null })
      }
      this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: ticket.id, assignmentId: run.assignmentId })
      return
    }

    const summary = this.formatTerminalSummary(attempt, nextStatus, run)
    if (nextStatus.kind === 'done') {
      store.workflows.save({ ...run, phase: 'done', state: transition.state, error: null }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'ready', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${turn.round}:done`, resultRelay(updated, 'ready', summary).text)
    } else if (nextStatus.kind === 'dropped') {
      store.workflows.save({ ...run, phase: 'dropped', state: transition.state, error: null }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'dropped', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${turn.round}:dropped`, resultRelay(updated, 'dropped', summary).text)
    } else if (nextStatus.kind === 'limited') {
      store.workflows.save({ ...run, phase: 'limited', state: transition.state, error: summary }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${turn.round}:limited`, resultRelay(updated, 'blocked', summary).text)
    } else if (nextStatus.kind === 'blocked') {
      store.workflows.save({ ...run, phase: 'blocked', state: transition.state, error: summary }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${turn.round}:blocked`, resultRelay(updated, 'blocked', summary).text)
    } else {
      store.workflows.save({ ...run, phase: 'aborted', state: transition.state, error: summary }, run.revision)
    }
    store.afterCommit(() => { this.releaseRun(run.assignmentId) })
  }

  private async expireRun(ticketId: string, assignmentId: string): Promise<void> {
    const { store } = this.host
    let sessionIds: string[] = []
    const expired = store.atomic(() => {
      const ticket = store.tickets.get(ticketId)
      const latest = ticket && latestAssignment(ticket)
      const run = store.workflows.get(assignmentId)
      if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !run || !isLivePhase(run.phase)) return false
      if (run.deadline === null || this.now() < run.deadline) return false
      const aborted = advance(run.plan.definition, run.state, { kind: 'abort' })
      const nextState: State = aborted.ok
        ? aborted.state
        : { ...run.state, status: { kind: 'aborted' }, batch: [], received: [] }
      const mins = run.plan.definition.definition.limits.max_minutes
      const reason = `Workflow "${run.plan.id}" exceeded max_minutes limit (${mins ?? '?'} min).`
      store.workflows.save({ ...run, phase: 'expired', state: nextState, error: reason }, run.revision)
      this.host.effects.cancel('workflow', assignmentId)
      const updated = this.host.engine.report(ticketId, { state: 'blocked', summary: reason, question: null })
      this.host.sessions.relay(`wf:${assignmentId}:expired`, resultRelay(updated, 'blocked', reason).text)
      sessionIds = store.workflows.sessions(assignmentId)
      store.afterCommit(() => { this.releaseRun(assignmentId, reason) })
      return true
    })
    if (expired && sessionIds.length) {
      this.trackStop(ticketId, this.cleanupSessions(sessionIds, 'Workflow max_minutes expired', false))
    }
  }

  private blockRun(ticketId: string, assignmentId: string, expectedRevision: number, reason: string): void {
    try {
      this.host.store.atomic(() => {
        const ticket = this.host.store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        const run = this.host.store.workflows.get(assignmentId)
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !run || !isLivePhase(run.phase)) return
        if (run.revision !== expectedRevision) return
        this.host.store.workflows.save({ ...run, phase: 'blocked', error: reason }, run.revision)
        const updated = this.host.engine.report(ticketId, { state: 'blocked', summary: reason, question: null })
        this.host.sessions.relay(`wf:${assignmentId}:${run.revision}:blocked`, resultRelay(updated, 'blocked', reason).text)
        this.host.store.afterCommit(() => { this.releaseRun(assignmentId) })
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) return
      throw error
    }
  }

  private failRun(ticketId: string, assignmentId: string, expectedRevision: number, reason: string): void {
    try {
      this.host.store.atomic(() => {
        const ticket = this.host.store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        const run = this.host.store.workflows.get(assignmentId)
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !run || !isLivePhase(run.phase)) return
        if (run.revision !== expectedRevision) return
        this.host.store.workflows.save({ ...run, phase: 'failed', error: reason }, run.revision)
        const updated = this.host.engine.report(ticketId, { state: 'failed', summary: reason, question: null })
        this.host.sessions.relay(`wf:${assignmentId}:${run.revision}:failed`, resultRelay(updated, 'failed', reason).text)
        this.host.store.afterCommit(() => { this.releaseRun(assignmentId) })
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) return
      throw error
    }
  }

  private isolateCorrupt(ticketId: string, assignmentId: string, error: WorkflowCorruptError): void {
    const summary = `Workflow state corrupted (${assignmentId}): ${error.message}`
    this.options.health?.set({ state: 'error', detail: `ticket=${ticketId} assignment=${assignmentId}: ${error.name}`, at: new Date(this.now()).toISOString() })
    try {
      this.host.store.atomic(() => {
        this.host.store.workflows.markCorrupt(assignmentId, error.message)
        this.host.effects.cancel('workflow', assignmentId)
        const ticket = this.host.store.tickets.get(ticketId)
        if (ticket && liveTicket(ticket)) {
          const updated = this.host.engine.report(ticketId, { state: 'failed', summary, question: null })
          this.host.sessions.relay(`wf:${assignmentId}:corrupt`, resultRelay(updated, 'failed', summary).text)
        }
        this.host.store.afterCommit(() => { this.releaseRun(assignmentId, summary) })
      })
    } catch {
      // Do not propagate corruption from one ticket to other tickets.
    }
  }

  private async onStepIdle(binding: StepBinding, agent: Agent): Promise<void> {
    await agent.whenIdle()
    if (agent.status !== 'idle' || this.host.closing()) return
    const { store } = this.host
    const ticket = store.tickets.get(binding.ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== binding.assignmentId) return
    let run: Run | undefined
    try { run = store.workflows.get(binding.assignmentId) } catch { return }
    if (!run) return
    const turn = run.state.batch[0]
    if (!turn || turn.step !== binding.step || turn.round !== binding.round) return

    if (run.phase === 'submitted') {
      this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: run.ticketId, assignmentId: run.assignmentId })
      return
    }
    if (run.phase !== 'executing') return
    const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!attempt || attempt.output !== null) return

    // Confirm the initial step message was actually taken into session history before failing an unreported idle turn.
    const requestId = `wf:${binding.assignmentId}:${binding.round}`
    const promptMsgId = this.host.sessions.promptedId(requestId)
    const consumed = (this.consumedPrompts.get(binding.assignmentId)?.has(`${binding.sessionId}:${promptMsgId}`) ?? false)
      || agent.session.snapshotEvents().some(event => event.type === 'user/message' && event.data.id === promptMsgId)
    if (!consumed) return

    const refreshed = store.workflows.get(binding.assignmentId)
    const refreshedAttempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!refreshed || refreshed.phase !== 'executing' || refreshedAttempt?.output !== null) return
    this.failRun(
      binding.ticketId,
      binding.assignmentId,
      refreshed.revision,
      `Step "${binding.step}" (round ${binding.round}) ended its turn without calling report_step; natural language output cannot substitute for a step report.`,
    )
  }

  private onStepError(binding: StepBinding, error: unknown): void {
    if (this.host.closing()) return
    const { store } = this.host
    const ticket = store.tickets.get(binding.ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== binding.assignmentId) return
    let run: Run | undefined
    try { run = store.workflows.get(binding.assignmentId) } catch { return }
    if (!run || run.phase !== 'executing') return
    const turn = run.state.batch[0]
    if (!turn || turn.step !== binding.step || turn.round !== binding.round) return
    const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!attempt || attempt.output !== null) return
    this.failRun(binding.ticketId, binding.assignmentId, run.revision, `Step "${binding.step}" failed: ${String(error)}`)
  }

  private async buildStepMessage(ticket: Ticket, run: Run, stepId: string, round: number, signal: AbortSignal): Promise<string> {
    const { store } = this.host
    const source = sourceTrigger(this.host, ticket)
    const card = source ? await this.triggerCard(ticket, source.id, undefined, signal) : undefined
    const batch = batchOf(this.host, ticket).map(batchLine)
    const assignmentText = ticket.execution?.assignment ?? ''
    const { text: brief, chars, read } = capped(assignmentText, ASSIGNMENT_CHARS, `ticket/${ticket.id}/assignment`)

    // Include ONLY outputs of steps currently valid in `run.state.completed` (invalidated forward closures are excluded).
    const completedOutputs: Record<string, unknown>[] = []
    for (const [id, report] of run.state.completed) {
      const att = store.workflows.attempt(run.assignmentId, report.round)
      if (!att) continue
      completedOutputs.push({
        step: id,
        round: report.round,
        ...(report.label !== undefined ? { outcome: report.label } : {}),
        ...(att.output?.note !== undefined ? { note: att.output.note } : {}),
        ...(att.output?.document !== undefined ? { document: att.output.document } : {}),
        ...(att.decision?.action === 'input' ? { input_value: att.decision.value } : {}),
      })
    }

    // Include the most recent send-back reason targeting this step (or preceding this round).
    const allAttempts = store.workflows.attempts(run.assignmentId)
    let sendBack: Record<string, unknown> | undefined
    for (let i = allAttempts.length - 1; i >= 0; i--) {
      const prev = allAttempts[i]!
      if (prev.round >= round || !prev.routed) continue
      if (prev.review === 'sent_back' && prev.decision?.action === 'send_back') {
        sendBack = {
          from_step: prev.step,
          round: prev.round,
          outcome: prev.decision.outcome,
          comment: prev.decision.comment,
          ...(prev.output?.note ? { previous_note: prev.output.note } : {}),
        }
        break
      }
      const prevNode = run.plan.definition.nodes.get(prev.step)
      const prevLabel = prev.output?.outcome
      const prevRoute = prevNode?.routes.get(prevLabel)
      if (prevRoute?.kind === 'back') {
        sendBack = {
          from_step: prev.step,
          round: prev.round,
          outcome: prevLabel,
          ...(prev.output?.note ? { note: prev.output.note } : {}),
          ...(prev.output?.document ? { document: prev.output.document } : {}),
        }
        break
      }
    }

    const priorAssignmentsNote = ticket.assignments.length > 1
      ? 'This is a retried or resumed workflow run on an existing workspace. Inspect existing files, git diff, and history before making changes.'
      : undefined

    return JSON.stringify({
      ticket_id: ticket.id,
      title: ticket.title,
      workflow_id: run.plan.id,
      assignment_id: run.assignmentId,
      step: stepId,
      round,
      ...(brief ? { assignment: brief } : {}),
      ...(read ? { assignment_chars: chars, assignment_read: read } : {}),
      ...(card ? { trigger: card } : {}),
      ...(batch.length ? { batch } : {}),
      ...(priorAssignmentsNote ? { workspace_note: priorAssignmentsNote } : {}),
      ...(completedOutputs.length ? { completed_outputs: completedOutputs } : {}),
      ...(sendBack ? { send_back: sendBack } : {}),
    })
  }

  private async triggerCard(ticket: Ticket, triggerId: string, note?: string, signal?: AbortSignal): Promise<object | undefined> {
    const trigger = this.host.store.triggers.get(triggerId)
    if (!trigger) return undefined
    const parent = this.options.repliedTo?.(trigger)
    const seen = parent && (parent.id === ticket.origin.triggerId || ticket.inputs.some(item => item.kind === 'trigger' && item.triggerId === parent.id))
    const link = this.options.sourceLink ? await this.options.sourceLink(trigger, signal) : {}
    return triggerMessage(trigger, link, note, seen ? undefined : parent)
  }

  private formatInputQuestion(step: Run['plan']['definition']['definition']['steps'][number]): string {
    const lines = [`[Workflow Input: ${step.name} (${step.id})]`, step.prompt]
    if (step.input?.choices?.length) lines.push(`Choices: ${step.input.choices.join(', ')}`)
    if ('branches' in step) lines.push(`Outcomes: ${step.branches.map(b => b.label).join(', ')}`)
    if (step.input?.required === false) lines.push('(Optional input: empty value allowed.)')
    return lines.join('\n')
  }

  private formatReviewQuestion(
    step: Run['plan']['definition']['definition']['steps'][number],
    output: StepReport,
    routes: ReadonlyMap<string | undefined, { readonly kind: string }>,
  ): string {
    const lines = [`[Workflow Review: ${step.name} (${step.id})]`]
    if (output.outcome !== undefined) lines.push(`Proposed outcome: ${output.outcome}`)
    if (output.note) lines.push(`Note:\n${output.note}`)
    if (output.document) lines.push(`Document:\n${output.document}`)
    const backs = [...routes].filter(([, route]) => route.kind === 'back').map(([label]) => label!)
    lines.push(backs.length
      ? `Actions: approve, or send_back with one of [${backs.join(', ')}].`
      : 'Actions: approve (or stop ticket to cancel).')
    return lines.join('\n\n')
  }

  private formatTerminalSummary(attempt: Attempt, status: State['status'], run: Run): string {
    if (status.kind === 'done' || status.kind === 'dropped') {
      const body = attempt.output?.document ?? attempt.output?.note
        ?? (attempt.decision?.action === 'input' ? attempt.decision.value : '')
      return body || `Workflow "${run.plan.id}" finished (${status.kind}).`
    }
    if (status.kind === 'limited') {
      return status.by === 'max_rounds'
        ? `Workflow "${run.plan.id}" reached max_rounds limit (${run.plan.definition.definition.limits.max_rounds}).`
        : `Workflow "${run.plan.id}" step "${status.step}" branch "${status.label}" reached send_back limit.`
    }
    if (status.kind === 'blocked') {
      return `Workflow "${run.plan.id}" step "${status.step}" cannot send back to inactive target "${status.target}".`
    }
    return `Workflow "${run.plan.id}" aborted.`
  }

  private relayReport(ticket: Ticket, stableId: string, report: Parameters<typeof reportRelay>[1]): void {
    const relay = reportRelay(ticket, report)
    if (relay) this.host.sessions.relay(stableId, relay.text)
  }

  private phaseOfStatus(status: State['status']): RunPhase {
    switch (status.kind) {
      case 'running': return 'queued'
      case 'done': return 'done'
      case 'dropped': return 'dropped'
      case 'limited': return 'limited'
      case 'blocked': return 'blocked'
      case 'aborted': return 'aborted'
    }
  }

  private signalFor(assignmentId: string): AbortSignal {
    let controller = this.controllers.get(assignmentId)
    if (!controller) {
      let live = false
      try {
        const phase = this.host.store.workflows.get(assignmentId)?.phase
        live = phase !== undefined && isLivePhase(phase)
      } catch {
        live = false
      }
      if (!live) return AbortSignal.abort(new Error(`Workflow assignment "${assignmentId}" is no longer live`))
      controller = new AbortController()
      this.controllers.set(assignmentId, controller)
    }
    return AbortSignal.any([this.host.lifetime, controller.signal])
  }

  private armDeadline(ticketId: string, assignmentId: string, deadline: number | null): void {
    this.clearDeadline(assignmentId)
    if (deadline === null || this.host.closing()) return
    const remaining = deadline - this.now()
    if (remaining <= 0) {
      void this.trackTask(this.expireRun(ticketId, assignmentId))
      return
    }
    const delay = Math.min(remaining, MAX_TIMER_MS)
    const timer = setTimeout(() => {
      this.timers.delete(assignmentId)
      if (this.host.closing()) return
      if (this.now() < deadline) {
        this.armDeadline(ticketId, assignmentId, deadline)
      } else {
        void this.trackTask(this.expireRun(ticketId, assignmentId))
      }
    }, delay)
    timer.unref?.()
    this.timers.set(assignmentId, timer)
  }

  private clearDeadline(assignmentId: string): void {
    const timer = this.timers.get(assignmentId)
    if (timer) {
      clearTimeout(timer)
      this.timers.delete(assignmentId)
    }
  }

  /** Release all in-memory tracking (timer, AbortController, consumed prompt set) when an assignment reaches a terminal phase. */
  private releaseRun(assignmentId: string, abortReason?: string): void {
    this.clearDeadline(assignmentId)
    const controller = this.controllers.get(assignmentId)
    if (controller) {
      this.controllers.delete(assignmentId)
      if (abortReason !== undefined) controller.abort(new Error(abortReason))
    }
    this.consumedPrompts.delete(assignmentId)
  }

  private safeSessionBinding(sessionId: string): StepBinding | undefined {
    try { return this.host.store.workflows.session(sessionId) }
    catch { return undefined }
  }

  private async cleanupSessions(sessionIds: readonly string[], reason: string, keepInbox: boolean): Promise<void> {
    await Promise.allSettled(sessionIds.map(async id => {
      this.liveTurns.delete(id)
      const agent = this.host.context.agents.get(id as SessionId)
      if (agent) agent.cancel({ kind: 'user' }, { keepInbox })
      await stopBackground(this.host.context, id, reason, keepInbox).catch(() => {})
      if (agent) await until(agent.whenIdle(), undefined, SHUTDOWN_STOP_MS)
    }))
  }

  private trackStop(ticketId: string, work: Promise<void>): void {
    const prev = this.stopping.get(ticketId)
    const entry = Promise.all([prev, work.catch(() => {})]).then(() => {})
      .finally(() => { if (this.stopping.get(ticketId) === entry) this.stopping.delete(ticketId) })
    this.stopping.set(ticketId, entry)
    void this.trackTask(work)
  }

  private async waitStopping(ticketId: string): Promise<void> {
    const pending = this.stopping.get(ticketId)
    if (pending) await until(pending, this.host.lifetime)
  }

  private trackTask(work: Promise<void>): Promise<void> {
    const tracked = work.catch(error => {
      this.options.health?.set({ state: 'error', detail: String(error).slice(0, 300), at: new Date(this.now()).toISOString() })
    }).finally(() => { this.tasks.delete(tracked) })
    this.tasks.add(tracked)
    return tracked
  }
}
