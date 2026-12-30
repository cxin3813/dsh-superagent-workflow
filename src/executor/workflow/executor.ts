/**
 * Phase 3 parallel workflow runtime implementing `Executor` and `WorkflowPort`.
 * Coordinates per-turn `WorkerSlots` admission via the shared `launch` queue, isolated Git worktree lanes,
 * temporary-index `allowed_paths` auditing, deterministic trial integration, single-shot publication, and restart reconciliation.
 */
import { randomUUID } from 'node:crypto'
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
import { advance, begin, type Report as RouterReport, type State, type Turn } from '../../workflow/router.ts'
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
import { WorkflowLibraryError } from './approval.ts'
import {
  Decision,
  ReportArgs,
  WorkflowConflictError,
  WorkflowCorruptError,
  WorkflowError,
  aggregateRunPhase,
  batchUsesGit,
  effectiveAttemptOutcome,
  effectivePermission,
  isLivePhase,
  isWorkflowSessionId,
  isWritableModelTurn,
  workflowSessionId,
  type Attempt,
  type Audit,
  type Baseline,
  type BatchCheckpoint,
  type BatchRecord,
  type HumanDecision,
  type Receipt,
  type Run,
  type RunPhase,
  type StepBinding,
  type StepLaunch,
  type StepReport,
  type TurnCheckpoint,
  type TurnPhase,
  type WorkflowHost,
  type WorkflowPort,
  type WorkflowView,
  type WorkflowViewTurn,
} from './contracts.ts'
import {
  LaneError,
  gitLanes,
  listUnownedLaneDirectories,
  verifyTurnRefAudit,
  type GitLanes,
  type LaneBatch,
  type LaneHost,
  type LaneResult,
} from './git-lanes.ts'

/** Maximum timeout for one `setTimeout` segment (safely below Node's 32-bit signed integer cap). */
const MAX_TIMER_MS = 2_000_000_000
/** Bounded wait for a submitted step session to go idle and stop residual background work. */
const SUBMITTED_WAIT_MS = 30_000
/** Bounded wait for stopping a workflow session during `stop()` or `shutdown()`. */
const SHUTDOWN_STOP_MS = 10_000
/** Bounded timeout for local Git publication critical section (independent of user cancel signal). */
const PUBLISH_TIMEOUT_MS = 60_000
/** Bounded timeout for Git lane cleanup operations (independent of aborted business signals). */
const CLEANUP_TIMEOUT_MS = 15_000

const fromPerson = (input?: TicketInput): boolean =>
  input?.kind === 'trigger' ? !!input.human && !input.context : input?.kind === 'text'

/** Optional runtime extensions accepted by `WorkflowExecutor` beyond the minimal `WorkflowHost`. */
export interface WorkflowExecutorOptions {
  readonly health?: HealthEntry
  readonly sourceLink?: (trigger: Trigger, signal?: AbortSignal) => Promise<{ source_url?: string; source_url_read?: string }>
  readonly repliedTo?: (trigger: Trigger) => Trigger | undefined
  readonly now?: () => number
  readonly submittedWaitMs?: number
  /** Optional `GitLanes` override (e.g. for wrapping real Git lanes in fault-injection tests). */
  readonly lanes?: GitLanes
}

/**
 * Parallel workflow executor that owns all writes to `workflow_runs`, `workflow_steps`, and `workflow_batches`.
 * Admits each model turn individually through the shared `launch` queue and `WorkerSlots`, isolates writable branches in
 * detached Git worktrees, audits `allowed_paths` via private temporary indexes, trial-integrates in declaration order,
 * publishes once per batch with SQLite journal reconciliation, and cleanly recovers across crashes and restarts.
 */
export class WorkflowExecutor implements Executor, WorkflowPort {
  private readonly disposers: (() => void)[] = []
  private readonly controllers = new Map<string, AbortController>()
  private readonly turnControllers = new Map<string, AbortController>()
  private readonly timers = new Map<string, ReturnType<typeof setTimeout>>()
  private readonly stopping = new Map<string, Promise<void>>()
  /** In-flight batch publishers keyed by `assignmentId` (for same-assignment dedup). */
  private readonly publishers = new Map<string, Promise<void>>()
  /** In-flight batch publishers keyed by `ticketId` (so a new assignment waits for an old publisher on the same checkout). */
  private readonly ticketPublishers = new Map<string, Promise<void>>()
  /** Active lane/Git writer tasks (launch, seal, integrate, publish) grouped by `assignmentId` so cleanup never races a writer. */
  private readonly assignmentWriters = new Map<string, Set<Promise<void>>>()
  /** Handed-off workflow step sessions currently holding a worker slot (keyed by `sessionId`). */
  private readonly liveSlots = new Map<string, StepBinding>()
  /** Active per-session settle/audit tasks so one slow brother never blocks another's timeout or audit. */
  private readonly settlingTasks = new Map<string, Promise<void>>()
  /** Initial step prompt message IDs observed in `user/message` session events, grouped by `assignmentId`. */
  private readonly consumedPrompts = new Map<string, Set<string>>()
  /** Tracked async tasks awaited boundedly during `shutdown()`. */
  private readonly tasks = new Set<Promise<void>>()
  /** Cached idempotent shutdown promise. */
  private shutdownPromise?: Promise<void>
  private readonly now: () => number
  private readonly submittedWaitMs: number
  private readonly laneHost: LaneHost
  private readonly lanes: GitLanes
  /** Suppresses reactive `agent/status` / `agent/error` reverse-driving while `resume()` cleans up stale sessions. */
  private reconciling = false

  constructor(
    private readonly host: WorkflowHost,
    private readonly options: WorkflowExecutorOptions = {},
  ) {
    this.now = options.now ?? (() => Date.now())
    this.submittedWaitMs = options.submittedWaitMs ?? SUBMITTED_WAIT_MS
    this.laneHost = {
      stateDir: host.stateDir,
      subprocess: host.context.subprocess,
      gitIdentity: () => host.gitIdentity(),
    }
    this.lanes = options.lanes ?? gitLanes(this.laneHost)
    host.effects.handle('workflow', payload => this.drive(payload.ticketId, payload.assignmentId), {
      limit: () => {
        if (host.closing()) return 0
        if (!host.paused()) return 8
        return this.hasUrgentWork() ? 4 : 0
      },
      retry: [2000, 60_000],
    })
  }

  /** Read-only preflight used before either explicit retry can replace an assignment. */
  assertStartable(ticketId: string): void {
    const { store } = this.host
    if (!store.workflows.isBound(ticketId)) return
    this.host.authorize(ticketId)
    const ticket = store.tickets.get(ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (latest) this.readRun(ticketId, latest.id)
  }

  /** On revocation, check only that version's active runs, including paused or human-waiting runs. */
  recheckVersion(key: string, version: number): void {
    for (const { ticketId, assignmentId } of this.host.store.workflows.assignmentsForVersion(key, version)) {
      this.checkAuthorization(ticketId, assignmentId)
    }
  }

  /** Synchronous `Executor.start`: no failed authorization may unwind a passive Engine wake or input write. */
  start(ticket: Ticket, assignment: Assignment): void {
    const { store } = this.host
    const enqueue = () => this.host.effects.enqueue('workflow', assignment.id, { ticketId: ticket.id, assignmentId: assignment.id })
    let plan
    let existing
    try {
      plan = store.workflows.plan(ticket.id)
      if (!plan) throw new WorkflowCorruptError(`Workflow ticket ${ticket.id}: missing plan binding`)
      existing = this.readRun(ticket.id, assignment.id)
      this.host.authorize(ticket.id)
    } catch (error) {
      if (error instanceof WorkflowCorruptError) { enqueue(); return }
      if (!(error instanceof WorkflowLibraryError) || !plan) throw error
      if (!existing) {
        store.workflows.insert({
          ticketId: ticket.id, assignmentId: assignment.id, plan, phase: 'blocked', revision: 0,
          startedAt: this.now(), deadline: null, error: error.message,
          state: { status: { kind: 'aborted' }, rounds: 0, batch: [], received: [], completed: new Map(), backs: new Map() },
        })
      }
      if (!existing || isLivePhase(existing.phase) || this.terminalReportDue(existing, ticket)) enqueue()
      return
    }
    if (!existing) {
      const initial = begin(plan.definition)
      const startedAt = this.now()
      const maxMinutes = plan.definition.definition.limits.max_minutes
      const deadline = maxMinutes !== undefined ? startedAt + maxMinutes * 60_000 : null
      const running = initial.state.status.kind === 'running'
      const batch = running ? this.buildInitialBatch(assignment.id, plan, initial.state.batch) : undefined
      const phase: RunPhase = running
        ? aggregateRunPhase(batch!.checkpoint.turns, null)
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
      if (batch) {
        this.insertBatchAndInputs(store, batch, plan)
      }
      store.afterCommit(() => { this.armDeadline(ticket.id, assignment.id, deadline) })
    }
    this.host.effects.enqueue('workflow', assignment.id, { ticketId: ticket.id, assignmentId: assignment.id })
  }

  /** Synchronous `Executor.deliver`: enqueues the `workflow` effect without synchronously re-entering Engine. */
  deliver(ticket: Ticket, assignment: Assignment): void {
    this.host.effects.enqueue('workflow', assignment.id, { ticketId: ticket.id, assignmentId: assignment.id })
  }

  /** Synchronous `Executor.stop`: cancels queued work, closes live run/batch atomically, and stops sessions + cleans up `afterCommit`. */
  stop(ticket: Ticket, assignment: Assignment, reason: string): void {
    const { store } = this.host
    const stopReason = reason || 'stopped'
    this.host.effects.cancel('workflow', assignment.id)
    this.cancelAssignmentLaunches(assignment.id)

    let run: Run | undefined
    let activeBatch: BatchRecord | undefined
    let corrupt = false
    try {
      run = store.workflows.get(assignment.id)
      activeBatch = store.workflows.activeBatch(assignment.id)
    } catch {
      corrupt = true
      run = undefined
      activeBatch = undefined
    }

    const wasPublishing = activeBatch?.checkpoint.git.kind === 'publishing'
    if (run && isLivePhase(run.phase)) {
      const aborted = advance(run.plan.definition, run.state, { kind: 'abort' })
      const nextState: State = aborted.ok
        ? aborted.state
        : { ...run.state, status: { kind: 'aborted' }, batch: [], received: [] }
      store.workflows.save({ ...run, phase: 'aborted', state: nextState, error: stopReason }, run.revision)
    }
    if (activeBatch) {
      const resolution = wasPublishing ? 'inspect' : 'discarded'
      store.workflows.saveBatch({ ...activeBatch, resolution }, 'active')
    } else if (corrupt) {
      store.workflows.closeActiveBatchRaw(assignment.id, 'inspect')
    }

    const sessionIds = store.workflows.sessions(assignment.id)
    const closedBatch = activeBatch && !wasPublishing ? { ...activeBatch, resolution: 'discarded' as const } : undefined
    const ticketDir = ticket.execution?.directory ?? ''

    store.afterCommit(() => {
      this.releaseRun(assignment.id, stopReason)
      this.trackStop(ticket.id, this.cleanupAfterStop(ticket.id, assignment.id, sessionIds, stopReason, closedBatch, ticketDir, wasPublishing))
    })
  }

  /** Validate and atomically record one step turn's `report_step` submission without awaiting agent idle in the tool stack. */
  report(binding: StepBinding, args: StepReport, signal: AbortSignal): Receipt {
    if (
      signal.aborted
      || this.host.lifetime.aborted
      || this.host.closing()
      || this.controllers.get(binding.assignmentId)?.signal.aborted
      || this.turnControllers.get(binding.sessionId)?.signal.aborted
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
        const run = this.readRun(binding.ticketId, binding.assignmentId)
        if (!run) {
          return { accepted: false, reason: `Workflow run "${binding.assignmentId}" does not exist.` }
        }
        if (run.deadline !== null && this.now() >= run.deadline) {
          return { accepted: false, reason: 'Workflow run exceeded max_minutes deadline.' }
        }
        if (!isLivePhase(run.phase)) {
          return { accepted: false, reason: `Step "${binding.step}" round ${binding.round} cannot accept report in phase "${run.phase}".` }
        }
        this.host.authorize(run.ticketId)
        const batch = this.ensureActiveBatch(run)
        if (batch.checkpoint.dropRound !== null) {
          return { accepted: false, reason: 'Workflow batch was dropped; sibling reports are no longer accepted.' }
        }
        const turnIdx = batch.checkpoint.turns.findIndex(t => t.step === binding.step && t.round === binding.round)
        if (turnIdx < 0) {
          const activeList = run.state.batch.map(t => `${t.step}#${t.round}`).join(', ') || 'none'
          return {
            accepted: false,
            reason: `Stale step report: active turns are [${activeList}], not "${binding.step}" round ${binding.round}.`,
          }
        }
        const tc = batch.checkpoint.turns[turnIdx]!
        if (tc.phase !== 'executing') {
          return { accepted: false, reason: `Step "${binding.step}" round ${binding.round} cannot accept report in turn phase "${tc.phase}".` }
        }
        const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
        if (!attempt || !attempt.binding || attempt.binding.sessionId !== binding.sessionId) {
          return { accepted: false, reason: `Session "${binding.sessionId}" does not own step "${binding.step}" round ${binding.round}.` }
        }
        if (attempt.output !== null) {
          return { accepted: false, reason: `Step "${binding.step}" round ${binding.round} has already been submitted.` }
        }

        const node = run.plan.definition.nodes.get(tc.step)!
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

        const nextTurns = batch.checkpoint.turns.map((item, idx) =>
          idx === turnIdx ? { ...item, phase: 'submitted' as const } : item,
        )
        const route = node.routes.get(clean.outcome)
        const immediateDrop = step.mode === 'auto' && route?.kind === 'end' && route.end === 'dropped'
        const dropRound = immediateDrop ? binding.round : batch.checkpoint.dropRound
        const nextBatch: BatchRecord = {
          ...batch,
          checkpoint: { ...batch.checkpoint, turns: nextTurns, dropRound },
        }
        store.workflows.saveBatch(nextBatch, 'active')
        store.workflows.save({ ...run, phase: aggregateRunPhase(nextTurns, dropRound), error: null }, run.revision)

        if (immediateDrop) {
          this.cancelSiblingLaunchesAndSessions(store, run.ticketId, run.assignmentId, nextBatch, binding.round, `Sibling step "${binding.step}" reported dropped`)
        }
        this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: run.ticketId, assignmentId: run.assignmentId })
        return { accepted: true }
      })
    } catch (error) {
      if (error instanceof WorkflowLibraryError) {
        this.handleAuthorizationFailure(binding.ticketId, binding.assignmentId, error)
        return { accepted: false, reason: error.message }
      }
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
      if (error instanceof WorkflowError || error instanceof WorkflowLibraryError || error instanceof WorkflowCorruptError) return { accepted: false, reason: error.message }
      throw error
    }
  }

  /** Management HTTP entrypoint for submitting a human decision for any pending turn in the active batch. */
  submitDecision(ticketId: string, raw: unknown): { accepted: true } {
    const args = Decision.parse(raw)
    try {
      return this.host.store.atomic(() => {
        const { store } = this.host
        const ticket = store.tickets.get(ticketId)
        const plan = store.workflows.plan(ticketId)
        if (!plan && store.workflows.isBound(ticketId)) throw new WorkflowCorruptError(`Workflow ticket ${ticketId}: missing plan binding`)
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
        if (!isLivePhase(run.phase)) {
          throw new WorkflowError(409, `Workflow run is no longer active (phase "${run.phase}")`)
        }
        this.host.authorize(run.ticketId)
        const batch = this.ensureActiveBatch(run)
        if (batch.checkpoint.dropRound !== null) {
          throw new WorkflowError(409, 'Workflow batch has already been dropped')
        }
        const turnIdx = batch.checkpoint.turns.findIndex(t => t.step === args.step && t.round === args.round)
        if (turnIdx < 0) {
          const activeList = run.state.batch.map(t => `${t.step}#${t.round}`).join(', ') || 'none'
          throw new WorkflowError(409, `Active turns are [${activeList}], not ${args.step}#${args.round}`)
        }
        const tc = batch.checkpoint.turns[turnIdx]!
        const node = run.plan.definition.nodes.get(tc.step)!
        const { step } = node

        let nextAttempt: Attempt
        let effectiveOutcome: string | undefined

        if (args.action === 'input') {
          if (tc.phase !== 'input') {
            throw new WorkflowError(409, `Cannot submit input while turn "${tc.step}"#${tc.round} is in phase "${tc.phase}"`)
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
          nextAttempt = {
            assignmentId: run.assignmentId,
            step: tc.step,
            round: tc.round,
            binding: null,
            output,
            decision: args,
            review: 'none',
            routed: false,
            updatedAt: this.now(),
          }
          effectiveOutcome = args.outcome
        } else {
          if (tc.phase !== 'review') {
            throw new WorkflowError(409, `Cannot ${args.action} while turn "${tc.step}"#${tc.round} is in phase "${tc.phase}"`)
          }
          const attempt = store.workflows.attempt(run.assignmentId, tc.round)
          if (!attempt || !attempt.output || attempt.review !== 'pending') {
            throw new WorkflowError(409, `Step "${tc.step}" round ${tc.round} is not awaiting review`)
          }
          if (args.action === 'approve') {
            nextAttempt = { ...attempt, decision: args, review: 'approved', updatedAt: this.now() }
            effectiveOutcome = attempt.output.outcome
          } else {
            const backRoute = node.routes.get(args.outcome)
            if (backRoute?.kind !== 'back') {
              const allowedBacks = [...node.routes].filter(([, route]) => route.kind === 'back').map(([label]) => label!)
              throw new WorkflowError(
                400,
                allowedBacks.length
                  ? `Outcome ${JSON.stringify(args.outcome)} is not a back branch; allowed back outcomes: ${allowedBacks.map(b => JSON.stringify(b)).join(', ')}`
                  : `Step "${tc.step}" has no back branch to send back to`,
              )
            }
            nextAttempt = { ...attempt, decision: args, review: 'sent_back', updatedAt: this.now() }
            effectiveOutcome = args.outcome
          }
        }

        const nextTurns = batch.checkpoint.turns.map((item, idx) =>
          idx === turnIdx ? { ...item, phase: 'ready' as const } : item,
        )
        const route = node.routes.get(effectiveOutcome)

        // Case 1: human decision resolves directly to `dropped` -> immediately freeze and drop the run!
        if (route?.kind === 'end' && route.end === 'dropped') {
          const frozenBatch: BatchRecord = {
            ...batch,
            checkpoint: { ...batch.checkpoint, turns: nextTurns, dropRound: tc.round },
          }
          store.workflows.put(nextAttempt)
          this.finalizeDroppedInTx(ticket, run, frozenBatch, nextAttempt)
          return { accepted: true as const }
        }

        const allReady = nextTurns.every(t => t.phase === 'ready')
        const report: RouterReport = effectiveOutcome === undefined
          ? { step: tc.step, round: tc.round }
          : { step: tc.step, round: tc.round, label: effectiveOutcome }

        // Case 2: non-last turn in a multi-turn batch -> advance partial `received` and keep batch open.
        if (!allReady) {
          const tr = advance(run.plan.definition, run.state, { kind: 'reported', report })
          if (!tr.ok) {
            throw new WorkflowError(400, `Workflow router refused transition for "${tc.step}"#${tc.round}: ${tr.reason}`)
          }
          store.workflows.put(nextAttempt)
          const nextBatch: BatchRecord = { ...batch, checkpoint: { ...batch.checkpoint, turns: nextTurns } }
          store.workflows.saveBatch(nextBatch, 'active')
          store.workflows.save({ ...run, phase: aggregateRunPhase(nextTurns, null), state: tr.state, error: null }, run.revision)
          this.updateAttentionAfterDecisionInTx(ticket, run, nextBatch, tc)
          this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: ticket.id, assignmentId: run.assignmentId })
          return { accepted: true as const }
        }

        // Case 3: last turn in the batch is now ready -> check whether async Git publication is required.
        const preview = advance(run.plan.definition, run.state, { kind: 'reported', report })
        if (!preview.ok) {
          throw new WorkflowError(400, `Workflow router refused transition for "${tc.step}"#${tc.round}: ${preview.reason}`)
        }
        const nextBatch: BatchRecord = { ...batch, checkpoint: { ...batch.checkpoint, turns: nextTurns } }
        const needsAsyncGit = this.batchNeedsGitPublish(nextBatch, preview.state, ticket)

        if (!needsAsyncGit) {
          store.workflows.put(nextAttempt)
          this.commitSettledBatchInTx(ticket, run, nextBatch, report, undefined)
          return { accepted: true as const }
        }

        // Async Git integration & publication required: keep `received` as-is (so `ready - received` uniquely identifies this last turn),
        // transition run to `submitted`, and clear the old waiting attention immediately.
        store.workflows.put(nextAttempt)
        store.workflows.saveBatch(nextBatch, 'active')
        store.workflows.save({ ...run, phase: 'submitted', error: null }, run.revision)
        const progress = `Workflow step "${tc.step}" (round ${tc.round}) confirmed; integrating batch changes.`
        this.host.engine.report(ticket.id, { state: 'progress', summary: progress, question: null })
        this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: ticket.id, assignmentId: run.assignmentId })
        return { accepted: true as const }
      })
    } catch (error) {
      if (error instanceof WorkflowLibraryError || error instanceof WorkflowCorruptError) {
        const ticket = this.host.store.tickets.get(ticketId)
        if (ticket && latestAssignment(ticket)?.id === args.assignment_id) {
          this.handleAuthorizationFailure(ticketId, args.assignment_id, error)
        }
      }
      if (error instanceof WorkflowConflictError) {
        throw new WorkflowError(409, error.message)
      }
      throw error
    }
  }

  /** Build the read-only `WorkflowView` for `GET tickets/:id/workflow` including `batch` and pending-first `current`. */
  view(ticketId: string): WorkflowView {
    const { store } = this.host
    const ticket = store.tickets.get(ticketId)
    const plan = store.workflows.plan(ticketId)
    if (!plan && store.workflows.isBound(ticketId)) throw new WorkflowCorruptError(`Workflow ticket ${ticketId}: missing plan binding`)
    if (!ticket || !plan) throw new WorkflowError(404, 'Workflow ticket not found')
    const assignmentId = latestAssignment(ticket)?.id ?? store.workflows.latestAssignmentId(ticketId)
    const run = assignmentId ? this.readRun(ticketId, assignmentId) : undefined
    if (!run) throw new WorkflowError(404, 'Workflow run not found')

    const activeBatch = isLivePhase(run.phase) ? store.workflows.activeBatch(run.assignmentId) : undefined
    const batchViews: (WorkflowViewTurn & { phase: TurnPhase })[] = []
    for (let i = 0; i < run.state.batch.length; i++) {
      const turn = run.state.batch[i]!
      const node = run.plan.definition.nodes.get(turn.step)!
      const { step } = node
      const attempt = store.workflows.attempt(run.assignmentId, turn.round)
      const tc = activeBatch?.checkpoint.turns[i]
      const turnPhase: TurnPhase = tc
        ? tc.phase
        : (step.mode === 'input'
          ? 'input'
          : (run.phase === 'queued' || run.phase === 'executing' || run.phase === 'submitted' || run.phase === 'review'
            ? run.phase
            : 'queued'))
      batchViews.push({
        step: turn.step,
        round: turn.round,
        prompt: step.prompt,
        choices: step.input?.choices ? [...step.input.choices] : [],
        required: step.input?.required ?? true,
        outcomes: 'branches' in step ? step.branches.map(branch => branch.label) : [],
        back: [...node.routes].filter(([, route]) => route.kind === 'back').map(([label]) => label!),
        output: attempt?.output ?? null,
        session_id: attempt?.binding?.sessionId ?? null,
        phase: turnPhase,
      })
    }

    const picked = batchViews.find(t => t.phase === 'input' || t.phase === 'review')
      ?? batchViews.find(t => t.phase !== 'ready')
      ?? batchViews[0]
    let current: WorkflowViewTurn | null = null
    if (picked) {
      const { phase: _phase, ...rest } = picked
      current = rest
    }

    let lastOutput = store.workflows.latestRoutedAttempt(run.assignmentId)?.output ?? null
    if (lastOutput === null && run.phase === 'blocked') {
      const blockedAttempt = [...store.workflows.attempts(run.assignmentId)]
        .reverse()
        .find(att => att.output !== null)
      lastOutput = current?.output ?? blockedAttempt?.output ?? null
    }
    return {
      lastOutput,
      assignment_id: run.assignmentId,
      workflow_id: run.plan.id,
      phase: run.phase,
      revision: run.revision,
      current,
      batch: batchViews,
      error: run.error,
    }
  }

  /** Execute one step turn admitted through the shared `launch` effect queue and `WorkerSlots`. */
  async launch(payload: StepLaunch, effectKey?: string): Promise<void> {
    const { ticketId, assignmentId, batchId, turn } = payload
    const sessionId = workflowSessionId(assignmentId, turn.step, turn.round)
    if (effectKey !== undefined && effectKey !== sessionId) return
    if (this.host.closing()) throw new Later('dsh-superagent is stopping')
    if (this.host.paused()) throw new Later('Processing is paused')

    const { store } = this.host
    const initialCheck = this.readLaunchableTurn(ticketId, assignmentId, batchId, turn)
    if (initialCheck === 'corrupt') return
    if (!initialCheck) return

    // Fail fast with `Later` while previous stop/publisher cleanup runs on this ticket so we never hold an Effects concurrency slot idle.
    if (this.hasActiveStoppingOrPublisher(ticketId)) {
      throw new Later('Previous workflow stop or publication cleanup is still in progress')
    }

    // Track the entire launch lifecycle as an assignment writer so cleanup waits before deleting lanes.
    await this.trackWriter(assignmentId, async () => {
      // Reserve a worker slot synchronously before any further await.
      this.host.slots.reserve(sessionId, 'launch')
      let movedToStarting = false
      let accepted = false
      let signal: AbortSignal | undefined
      let createdLane: { batch: LaneBatch; turn: Turn } | undefined
      try {
        signal = this.turnSignalFor(assignmentId, sessionId)
        const started = store.atomic(() => {
          if (this.host.closing()) throw new Later('dsh-superagent is stopping')
          if (this.host.paused()) throw new Later('Processing is paused')
          signal!.throwIfAborted()
          const snap = this.readLaunchableTurn(ticketId, assignmentId, batchId, turn)
          if (!snap || snap === 'corrupt') return undefined
          const { ticket, run, batch, turnIdx } = snap
          const nextTurns = batch.checkpoint.turns.map((item, idx) =>
            idx === turnIdx ? { ...item, phase: 'starting' as const } : item,
          )
          const nextBatch: BatchRecord = { ...batch, checkpoint: { ...batch.checkpoint, turns: nextTurns } }
          store.workflows.saveBatch(nextBatch, 'active')
          store.workflows.save({ ...run, phase: aggregateRunPhase(nextTurns, null), error: null }, run.revision)
          return { ticket, run, batch: nextBatch }
        })
        if (!started) return
        movedToStarting = true

        const checkStillStarting = () => {
          if (this.host.closing()) throw new Later('dsh-superagent is stopping')
          if (this.host.paused()) throw new Later('Processing is paused')
          signal!.throwIfAborted()
          const t = store.tickets.get(ticketId)
          const a = t && latestAssignment(t)
          const r = this.readRun(ticketId, assignmentId)
          const b = store.workflows.activeBatch(assignmentId)
          if (!t || !liveTicket(t) || a?.id !== assignmentId || a.state === 'ended' || !r || !isLivePhase(r.phase) || !b || b.id !== batchId) {
            return undefined
          }
          if (r.deadline !== null && this.now() >= r.deadline) return undefined
          if (b.checkpoint.dropRound !== null) return undefined
          const tc = b.checkpoint.turns.find(item => item.step === turn.step && item.round === turn.round)
          if (!tc || tc.phase !== 'starting') return undefined
          this.host.authorize(ticketId)
          return { ticket: t, run: r, batch: b }
        }

        // First turn establishes workspace directory (and Git baseline if managed) before admitting siblings.
        const workspace = started.ticket.execution?.directory ?? ''
        const workspaceExists = workspace ? await stat(workspace).then(() => true, () => false) : false
        if (!checkStillStarting()) return
        if (!workspaceExists) {
          await this.host.prepareDirectory(started.ticket, signal)
        }
        let snap = checkStillStarting()
        if (!snap) return

        if (snap.batch.checkpoint.git.kind === 'needs_base') {
          let origin: Baseline
          try {
            origin = await this.lanes.baseline(workspace, signal)
          } catch (error) {
            if (signal.aborted || this.host.closing()) return
            if (error instanceof LaneError && (error.kind === 'baseline' || error.kind === 'owner' || error.kind === 'drift')) {
              this.blockRun(ticketId, assignmentId, error.message, turn.round)
              return
            }
            throw error
          }
          const savedBase = store.atomic(() => {
            const cur = checkStillStarting()
            if (!cur) return undefined
            if (cur.batch.checkpoint.git.kind !== 'needs_base') return cur
            const nextBatch: BatchRecord = {
              ...cur.batch,
              checkpoint: { ...cur.batch.checkpoint, git: { kind: 'open', origin } },
            }
            store.workflows.saveBatch(nextBatch, 'active')
            store.workflows.save({ ...cur.run, error: null }, cur.run.revision)
            this.enqueueNextQueuedSibling(cur.ticket.id, cur.run.assignmentId, nextBatch)
            return { ticket: cur.ticket, run: { ...cur.run, revision: cur.run.revision + 1 }, batch: nextBatch }
          })
          if (!savedBase) return
          snap = savedBase
        } else {
          // Workspace is prepared and baseline (if any) is already open; admit the next queued sibling to the tail of `launch`.
          store.atomic(() => {
            const cur = checkStillStarting()
            if (cur) this.enqueueNextQueuedSibling(cur.ticket.id, cur.run.assignmentId, cur.batch)
          })
        }

        // Resolve configured model candidates & select executor for this turn.
        const node = snap.run.plan.definition.nodes.get(turn.step)!
        const { step } = node
        const identities = new Map<number, Identity>()
        for (const [, report] of snap.run.state.completed) {
          const prev = store.workflows.attempt(assignmentId, report.round)
          if (prev?.binding) identities.set(report.round, prev.binding.identity)
        }
        const resolvedCandidates: { candidate: Candidate; selection: ModelSelection }[] = []
        for (const item of snap.run.plan.candidates) {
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
        snap = checkStillStarting()
        if (!snap) return

        const picked = selectExecutor(step, snap.run.state.completed, identities, resolvedCandidates.map(entry => entry.candidate))
        if (!picked.ok) {
          const reason = picked.reason === 'missing_review'
            ? `Workflow step "${step.id}" cannot run: review_of target "${picked.step}" has no completed executor identity.`
            : picked.reason === 'no_independent_candidate'
              ? `Workflow step "${step.id}" has no independent model candidate distinct from review_of [${step.options?.review_of?.join(', ') ?? ''}].`
              : `Workflow step "${step.id}" has no configured model candidates.`
          this.blockRun(ticketId, assignmentId, reason, turn.round)
          return
        }
        const resolvedSelection = resolvedCandidates.find(entry => entry.candidate === picked.candidate)!.selection

        // Create isolated Git lane worktree for managed writable turns; read-only & legacy turns use ticket directory.
        const managedWritable = batchUsesGit(snap.run.plan, snap.run.state.batch) && isWritableModelTurn(snap.run.plan, turn.step)
        let stepCwd = workspace
        if (managedWritable) {
          if (snap.batch.checkpoint.git.kind !== 'open') {
            this.blockRun(ticketId, assignmentId, `Workflow batch ${batchId} is missing an open Git baseline for writable turn "${turn.step}"#${turn.round}`, turn.round)
            return
          }
          const laneBatch: LaneBatch = {
            assignmentId,
            firstRound: snap.batch.firstRound,
            id: snap.batch.id,
            origin: snap.batch.checkpoint.git.origin,
          }
          try {
            stepCwd = await this.lanes.create(laneBatch, turn, signal)
            createdLane = { batch: laneBatch, turn }
          } catch (error) {
            if (signal.aborted || this.host.closing()) return
            if (error instanceof LaneError && (error.kind === 'owner' || error.kind === 'baseline' || error.kind === 'drift')) {
              this.blockRun(ticketId, assignmentId, error.message, turn.round)
              return
            }
            throw error
          }
        }
        snap = checkStillStarting()
        if (!snap) return

        const permission = effectivePermission(snap.run.plan.cap, step)
        const binding: StepBinding = {
          ticketId,
          assignmentId,
          step: turn.step,
          round: turn.round,
          sessionId,
          identity: { agent: 'dsh', route: picked.candidate.route },
          permission,
        }

        // Persist binding BEFORE `Sessions.ensure` so `agent/created`, preset narrowing, and ToolGuard find it by session_id.
        const persisted = store.atomic(() => {
          const cur = checkStillStarting()
          if (!cur) return false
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
          return true
        })
        if (!persisted) return

        await this.host.sessions.ensure(sessionId, stepCwd, `${snap.ticket.title} [${step.name}]`, 'worker', {
          binding,
          resolvedModel: resolvedSelection,
        })
        snap = checkStillStarting()
        if (!snap) return

        const taskMessage = await this.buildStepMessage(snap.ticket, snap.run, turn.step, turn.round, signal)
        snap = checkStillStarting()
        if (!snap) return

        // Transition turn `starting -> executing` immediately before prompting.
        const movedExecuting = store.atomic(() => {
          const cur = checkStillStarting()
          if (!cur) return false
          const nextTurns = cur.batch.checkpoint.turns.map(item =>
            item.step === turn.step && item.round === turn.round ? { ...item, phase: 'executing' as const } : item,
          )
          const nextBatch: BatchRecord = { ...cur.batch, checkpoint: { ...cur.batch.checkpoint, turns: nextTurns } }
          store.workflows.saveBatch(nextBatch, 'active')
          store.workflows.save({ ...cur.run, phase: aggregateRunPhase(nextTurns, null), error: null }, cur.run.revision)
          return true
        })
        if (!movedExecuting) return

        const requestId = `wf:${assignmentId}:${turn.round}`
        try {
          await this.host.sessions.prompt(
            sessionId,
            requestId,
            taskMessage,
            'queue',
            () => {
              if (this.host.closing()) throw new Later('dsh-superagent is stopping')
              if (this.host.paused()) throw new Later('Processing is paused')
              signal!.throwIfAborted()
              const t = store.tickets.get(ticketId)
              const a = t && latestAssignment(t)
              const r = this.readRun(ticketId, assignmentId)
              const b = store.workflows.activeBatch(assignmentId)
              const tc = b?.checkpoint.turns.find(item => item.step === turn.step && item.round === turn.round)
              if (!t || !liveTicket(t) || a?.id !== assignmentId || !r || !isLivePhase(r.phase) || !b || b.id !== batchId || b.checkpoint.dropRound !== null || tc?.phase !== 'executing') {
                throw new Error('Workflow step authorization changed before delivery')
              }
              if (r.deadline !== null && this.now() >= r.deadline) {
                throw new Error('Workflow run expired before delivery')
              }
              this.host.authorize(ticketId)
            },
            () => {
              // Zero-gap handoff from `slots.reserve(sessionId, 'launch')` to `liveSlots`.
              accepted = true
              this.liveSlots.set(sessionId, binding)
            },
            signal,
          )
        } catch (error) {
          if (accepted) {
            // Do not treat a post-accept flush failure as unsent; the turn is already executing.
            if (this.host.closing()) throw error
            return
          }
          if (this.host.closing() || error instanceof Later) {
            this.revertTurnToQueued(assignmentId, batchId, turn)
            throw error
          }
          if (signal.aborted) return
          if (this.handleAuthorizationFailure(ticketId, assignmentId, error)) return
          this.failRun(ticketId, assignmentId, `Failed to prompt step "${step.id}": ${error instanceof Error ? error.message : String(error)}`, turn.round)
          return
        }

        // Deliver any inputs that accumulated while waiting now that a step is executing.
        const latestTicket = store.tickets.get(ticketId)
        if (latestTicket?.undelivered.length) {
          this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
        }
      } catch (error) {
        if (this.host.closing() || error instanceof Later) {
          if (movedToStarting && !accepted) this.revertTurnToQueued(assignmentId, batchId, turn)
          throw error
        }
        // Always check local `signal.aborted` (turnController may have already been removed by sibling cancellation).
        if (signal?.aborted) return
        if (this.handleAuthorizationFailure(ticketId, assignmentId, error)) return
        const message = error instanceof Error ? error.message : String(error)
        if (/Workflow step model mismatch|session sandbox permissions could not be confirmed narrow/.test(message) || (error instanceof LaneError && error.kind !== 'git')) {
          this.blockRun(ticketId, assignmentId, message, turn.round)
        } else {
          this.failRun(ticketId, assignmentId, message, turn.round)
        }
      } finally {
        if (createdLane && !accepted && !this.host.closing()) {
          await this.lanes.removeTurn(createdLane.batch, createdLane.turn, AbortSignal.timeout(CLEANUP_TIMEOUT_MS)).catch(() => {})
        }
        this.host.slots.free(sessionId)
        this.host.effects.kick()
      }
    })
  }

  /** Immediately block a workflow run when a managed step attempts a write outside its allowed workspace/paths. */
  rejectWrite(binding: StepBinding, path: string): void {
    if (this.host.closing()) return
    const { store } = this.host
    let valid = false
    try {
      const ticket = store.tickets.get(binding.ticketId)
      const latest = ticket && latestAssignment(ticket)
      const run = store.workflows.get(binding.assignmentId)
      const batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(binding.assignmentId) : undefined
      const tc = batch?.checkpoint.turns.find(t => t.step === binding.step && t.round === binding.round)
      valid = !!(ticket && liveTicket(ticket) && latest?.id === binding.assignmentId && run && tc?.phase === 'executing' && batch?.checkpoint.dropRound === null)
    } catch {
      valid = false
    }
    if (!valid) return
    this.blockRun(
      binding.ticketId,
      binding.assignmentId,
      `Step "${binding.step}" (round ${binding.round}) attempted to write disallowed path ${JSON.stringify(path)}.`,
      binding.round,
    )
  }

  /** Subscribe to DSH agent and session events for `wf-*` step sessions. */
  install(): void {
    const ctx = this.host.context
    this.disposers.push(ctx.on('agent/disposed', ({ agent }) => {
      if (!isWorkflowSessionId(agent.id)) return
      const hadSlot = this.liveSlots.delete(agent.id)
      if (hadSlot) this.host.effects.kick()
      if (this.host.closing() || this.reconciling) return
      const binding = this.safeSessionBinding(agent.id)
      if (!binding) return
      // Unexpected disposal of an unsubmitted executing turn fails the run and cancels siblings.
      void this.trackTask(Promise.resolve().then(() => { this.onStepDisposed(binding) }))
    }))
    this.disposers.push(ctx.on('agent/status', ({ agent, status }) => {
      if (!isWorkflowSessionId(agent.id) || this.host.closing() || this.reconciling) return
      const binding = this.safeSessionBinding(agent.id)
      if (!binding) {
        if (status !== 'running' && this.liveSlots.delete(agent.id)) this.host.effects.kick()
        return
      }
      if (status === 'running') {
        this.liveSlots.set(agent.id, binding)
        return
      }
      if (status !== 'idle') return
      if (cancelled.delete(agent)) {
        if (this.liveSlots.delete(agent.id)) this.host.effects.kick()
        return
      }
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
      if (!isWorkflowSessionId(agent.id) || this.host.closing() || this.reconciling) return
      const binding = this.safeSessionBinding(agent.id)
      if (!binding) return
      if (this.liveSlots.delete(agent.id)) this.host.effects.kick()
      void this.trackTask(Promise.resolve().then(() => { this.onStepError(binding, error) }))
    }))
  }

  /** Reconcile persisted runs, batch checkpoints, publication windows, stale effects, and orphan Git lanes on startup. */
  async resume(): Promise<void> {
    const { store } = this.host
    this.reconciling = true
    try {
      const liveKeys = store.workflows.liveRunKeys()
      const activeBatchKeys = store.workflows.activeBatchKeys()
      const pendingCleanupKeys = store.workflows.pendingCleanup()
      const protectedBatchIds = new Set<string>()
      const seenAssignments = new Set<string>()

      // Also track all batch IDs referenced in workflow_batches for diagnostic unowned-dir scanning.
      const allKnownBatchIds = new Set<string>(
        store.db.prepare('SELECT batch_id FROM workflow_batches').all().map(r => String(r.batch_id)),
      )

      // 1. Reconcile every live workflow run.
      for (const { ticketId, assignmentId } of liveKeys) {
        seenAssignments.add(assignmentId)
        let run: Run | undefined
        let batch: BatchRecord | undefined
        try {
          run = store.workflows.get(assignmentId)
          batch = run ? store.workflows.activeBatch(assignmentId) : undefined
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

        // Ticket ended or assignment superseded.
        if (!ticket || !liveTicket(ticket) || !latest || latest.id !== assignmentId || latest.state === 'ended') {
          await this.cleanupSessions(store.workflows.sessions(assignmentId), 'Workflow assignment is no longer active', false)
          let closedResolution: 'applied' | 'discarded' | 'inspect' = 'discarded'
          if (batch?.checkpoint.git.kind === 'publishing') {
            const laneBatch: LaneBatch = { assignmentId, firstRound: batch.firstRound, id: batch.id, origin: batch.checkpoint.git.origin }
            const obs = await this.lanes.observe(laneBatch, batch.checkpoint.git.target, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
              .catch(() => ({ kind: 'diverged' as const, detail: 'Observation failed during resume', paths: [] }))
            closedResolution = obs.kind === 'target' ? 'applied' : obs.kind === 'base' ? 'discarded' : 'inspect'
          }
          store.atomic(() => {
            this.host.effects.cancel('workflow', assignmentId)
            this.cancelAssignmentLaunches(assignmentId)
            const fresh = store.workflows.get(assignmentId)
            const freshBatch = store.workflows.activeBatch(assignmentId)
            if (fresh && isLivePhase(fresh.phase)) {
              const aborted = advance(fresh.plan.definition, fresh.state, { kind: 'abort' })
              const nextState = aborted.ok ? aborted.state : { ...fresh.state, status: { kind: 'aborted' as const }, batch: [], received: [] }
              store.workflows.save({ ...fresh, phase: 'aborted', state: nextState, error: 'Stale run cleaned on resume' }, fresh.revision)
            }
            if (freshBatch) {
              store.workflows.saveBatch({ ...freshBatch, resolution: closedResolution }, 'active')
            }
          })
          continue
        }

        if (batch?.checkpoint.git.kind !== 'prepared' && batch?.checkpoint.git.kind !== 'publishing'
          && !this.checkAuthorization(ticketId, assignmentId)) continue

        // Expired deadline.
        if (run.deadline !== null && this.now() >= run.deadline) {
          if (batch?.checkpoint.git.kind === 'publishing') {
            await this.reconcilePublishingOnResume(ticket, run, batch, true)
          } else {
            await this.expireRun(ticketId, assignmentId)
          }
          continue
        }

        this.armDeadline(ticketId, assignmentId, run.deadline)

        // Backfill legacy v12 single-turn run if it has no batch record yet.
        if (!batch) {
          try {
            batch = store.atomic(() => this.ensureActiveBatch(run!))
          } catch (error) {
            if (error instanceof WorkflowCorruptError) {
              this.isolateCorrupt(ticketId, assignmentId, error)
              continue
            }
            throw error
          }
        }

        protectedBatchIds.add(batch.id)
        allKnownBatchIds.add(batch.id)

        // Prepared or publishing batch: reconcile strictly via Section 7.3 B/T table.
        if (batch.checkpoint.git.kind === 'prepared' || batch.checkpoint.git.kind === 'publishing') {
          await this.cleanupSessions(store.workflows.sessions(assignmentId), 'Workflow resumed during publication window', false)
          try { await this.reconcilePublishingOnResume(ticket, run, batch, false) }
          catch (error) { if (!this.handleAuthorizationFailure(ticketId, assignmentId, error)) throw error }
          continue
        }

        // Frozen dropped batch: stop siblings, verify trigger turn, and enqueue settlement.
        if (batch.checkpoint.dropRound !== null) {
          const dropRound = batch.checkpoint.dropRound
          const siblingSessions = store.workflows.attempts(assignmentId)
            .filter(att => att.round !== dropRound && att.binding)
            .map(att => att.binding!.sessionId)
          await this.cleanupSessions(siblingSessions, 'Workflow resumed with frozen drop', false)
          this.cancelAssignmentLaunches(assignmentId)
          const dropTurn = batch.checkpoint.turns.find(t => t.round === dropRound)
          if (dropTurn) {
            const dropAtt = store.workflows.attempt(assignmentId, dropRound)
            if (dropAtt?.binding) {
              await this.cleanupSessions([dropAtt.binding.sessionId], 'Workflow resumed after drop submission', false)
            }
          }
          this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
          continue
        }

        // Regular active batch (`none`, `needs_base`, or `open`): reconcile per turn.
        await this.reconcileActiveBatchOnResume(ticket, run, batch)
      }

      // 2. Close any orphaned active batch rows whose run is already terminal.
      for (const key of activeBatchKeys) {
        if (seenAssignments.has(key.assignmentId)) continue
        let rec: BatchRecord | undefined
        try { rec = store.workflows.batch(key.assignmentId, key.firstRound) }
        catch {
          store.workflows.closeActiveBatchRaw(key.assignmentId, 'inspect')
          continue
        }
        if (!rec || rec.resolution !== 'active') continue
        let resolution: 'applied' | 'discarded' | 'inspect' = 'discarded'
        if (rec.checkpoint.git.kind === 'publishing') {
          const laneBatch: LaneBatch = { assignmentId: rec.assignmentId, firstRound: rec.firstRound, id: rec.id, origin: rec.checkpoint.git.origin }
          const obs = await this.lanes.observe(laneBatch, rec.checkpoint.git.target, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
            .catch(() => ({ kind: 'diverged' as const, detail: 'Observation failed', paths: [] }))
          resolution = obs.kind === 'target' ? 'applied' : obs.kind === 'base' ? 'discarded' : 'inspect'
        }
        store.workflows.saveBatch({ ...rec, resolution }, 'active')
      }

      // 3. Restore pending starts and terminal reports that did not get a chance to run.
      for (const ticket of store.tickets.open().sort((a, b) => a.createdAt.localeCompare(b.createdAt))) {
        if (!store.workflows.isBound(ticket.id)) continue
        const latest = latestAssignment(ticket)
        if (!latest || latest.state === 'ended' || seenAssignments.has(latest.id)) continue
        let existing: Run | undefined
        try { existing = this.readRun(ticket.id, latest.id) }
        catch (error) {
          if (!(error instanceof WorkflowCorruptError)) throw error
          this.isolateCorrupt(ticket.id, latest.id, error)
          continue
        }
        if (existing && this.terminalReportDue(existing, ticket)) {
          if (!this.host.effects.pending('workflow', latest.id)) {
            this.host.effects.enqueue('workflow', latest.id, { ticketId: ticket.id, assignmentId: latest.id })
          }
        } else if (!existing && latest.state === 'pending' && !waitsForPerson(ticket)) {
          store.atomic(() => { this.start(ticket, latest) })
        }
      }

      // 4. Drop stale effects without losing an unreported terminal run or a pending corrupt binding.
      const queuedWorkflows = store.db.prepare("SELECT key, value FROM effect WHERE kind = 'workflow'").all()
      for (const row of queuedWorkflows) {
        const assignmentId = String(row.key)
        let run: Run | undefined
        try { run = store.workflows.get(assignmentId) }
        catch (error) { if (!(error instanceof WorkflowCorruptError)) throw error }
        const { ticketId } = JSON.parse(String(row.value)) as { ticketId: string }
        const ticket = store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || latest.state === 'ended'
          || (run ? !isLivePhase(run.phase) && !this.terminalReportDue(run, ticket) : !store.workflows.isBound(ticketId))) {
          this.host.effects.cancel('workflow', assignmentId)
        }
      }

      const queuedLaunches = store.db.prepare("SELECT key, value FROM effect WHERE kind = 'launch'").all()
      for (const row of queuedLaunches) {
        const effectKey = String(row.key)
        let parsedJson: unknown
        try { parsedJson = JSON.parse(String(row.value)) } catch { continue }
        if (!parsedJson || typeof parsedJson !== 'object' || !('turn' in parsedJson) || (parsedJson as { turn?: unknown }).turn === undefined) {
          continue
        }
        const check = this.isLaunchEffectStillValid(effectKey, parsedJson)
        if (!check) {
          this.host.effects.cancel('launch', effectKey)
        }
      }

      // 5. Clean up all closed batches (`applied` / `discarded`) with `cleanup_pending = 1`.
      const allPendingCleanup = new Map<string, { assignmentId: string; firstRound: number; id: string }>()
      for (const item of [...pendingCleanupKeys, ...store.workflows.pendingCleanup()]) {
        allPendingCleanup.set(item.id, item)
      }
      for (const batchKey of allPendingCleanup.values()) {
        if (protectedBatchIds.has(batchKey.id)) continue
        const ticketId = store.workflows.ticketIdOfAssignment(batchKey.assignmentId)
        if (ticketId && this.stopping.has(ticketId)) await this.waitStopping(ticketId)
        let rec: BatchRecord | undefined
        try { rec = store.workflows.batch(batchKey.assignmentId, batchKey.firstRound) }
        catch (error) {
          this.reportCleanupHealth(batchKey.id, `Skipping cleanup for corrupt batch record: ${String(error)}`)
          continue
        }
        if (!rec || !rec.cleanupPending || rec.resolution === 'active' || rec.resolution === 'inspect') continue
        const ticketDir = ticketId ? store.tickets.get(ticketId)?.execution?.directory ?? '' : ''
        await this.cleanupBatchRecord(rec, ticketDir)
      }

      // 6. Diagnostic check for any unowned directories under `<stateDir>/workflow-lanes/` (warn only; never auto-delete).
      const unowned = await listUnownedLaneDirectories(this.host.stateDir, allKnownBatchIds).catch(() => [])
      if (unowned.length > 0) {
        this.host.context.logger.warn('dsh-superagent found unowned workflow lane directories (not deleted): %s', unowned.join(', '))
      }
    } finally {
      this.reconciling = false
    }
  }

  /** Gracefully stop loaded `wf-*` sessions and await bounded publishers/tasks without converting live runs to business aborts. */
  shutdown(): Promise<void> {
    return this.shutdownPromise ??= this.doShutdown()
  }

  private async doShutdown(): Promise<void> {
    for (const timer of this.timers.values()) clearTimeout(timer)
    this.timers.clear()
    for (const controller of this.controllers.values()) controller.abort(new Error('dsh-superagent stopped'))
    this.controllers.clear()
    for (const controller of this.turnControllers.values()) controller.abort(new Error('dsh-superagent stopped'))
    this.turnControllers.clear()

    const sessionIds = this.host.store.workflows.allSessions()
    const stopSessionsAndTasks = async () => {
      await Promise.allSettled(sessionIds.map(async id => {
        const agent = this.host.context.agents.get(id as SessionId)
        if (agent) agent.cancel({ kind: 'user' }, { keepInbox: true })
        await stopBackground(this.host.context, id, 'dsh-superagent stopped', true).catch(() => {})
        if (agent) await until(agent.whenIdle(), undefined, SHUTDOWN_STOP_MS)
      }))
      await Promise.allSettled([
        ...this.settlingTasks.values(),
        ...this.tasks,
        ...this.stopping.values(),
      ])
    }
    const waitPublishers = async () => {
      await Promise.allSettled([...this.publishers.values()])
    }
    await Promise.allSettled([
      until(stopSessionsAndTasks(), undefined, SHUTDOWN_STOP_MS),
      until(waitPublishers(), undefined, PUBLISH_TIMEOUT_MS + 5_000),
    ])
    this.liveSlots.clear()
    this.consumedPrompts.clear()
  }

  /** Unsubscribe event listeners and clear in-memory timers. */
  dispose(): void {
    for (const dispose of this.disposers.splice(0)) dispose()
    for (const timer of this.timers.values()) clearTimeout(timer)
    this.timers.clear()
    this.controllers.clear()
    this.turnControllers.clear()
    this.consumedPrompts.clear()
  }

  /** Handed-off workflow step session slot keys (one per active running/settling turn) for `WorkerSlots`. */
  slotIds(): string[] {
    const ids: string[] = []
    for (const [sessionId] of this.liveSlots) {
      const agent = this.host.context.agents.get(sessionId as SessionId)
      if (!agent && !this.settlingTasks.has(sessionId)) {
        this.liveSlots.delete(sessionId)
        continue
      }
      ids.push(sessionId)
    }
    return ids
  }

  /** Distinct ticket IDs currently occupying one or more workflow worker slots (for ticket-level UI/status views). */
  runningIds(): string[] {
    const tickets = new Set<string>()
    for (const sessionId of this.slotIds()) {
      const binding = this.liveSlots.get(sessionId)
      if (binding) tickets.add(binding.ticketId)
    }
    return [...tickets]
  }

  private hasUrgentWork(): boolean {
    const now = this.now()
    const row = this.host.store.db.prepare(`
      SELECT 1 FROM workflow_runs
      WHERE phase = 'submitted'
         OR (phase IN ('queued','executing','input','review') AND deadline IS NOT NULL AND deadline <= ?)
      LIMIT 1
    `).get(now)
    return row !== undefined || this.host.store.workflows.hasPendingCleanup() || this.host.store.db.prepare(`
      SELECT 1 FROM effect e LEFT JOIN workflow_runs r ON r.assignment_id = e.key
      WHERE e.kind = 'workflow' AND (r.phase IN ('blocked','failed','limited','expired') OR r.assignment_id IS NULL)
      LIMIT 1`).get() !== undefined
  }

  private buildInitialBatch(assignmentId: string, plan: Run['plan'], batchTurns: readonly Turn[]): BatchRecord {
    const managed = batchUsesGit(plan, batchTurns)
    const turns: TurnCheckpoint[] = batchTurns.map(turn => {
      const step = plan.definition.nodes.get(turn.step)!.step
      return {
        step: turn.step,
        round: turn.round,
        phase: step.mode === 'input' ? 'input' : 'queued',
        audit: null,
      }
    })
    return {
      assignmentId,
      firstRound: batchTurns[0]!.round,
      id: randomUUID(),
      checkpoint: {
        version: 1,
        turns,
        git: managed ? { kind: 'needs_base' } : { kind: 'none' },
        dropRound: null,
        delivery: null,
      },
      resolution: 'active',
      cleanupPending: managed,
    }
  }

  private insertBatchAndInputs(store: WorkflowHost['store'], batch: BatchRecord, plan: Run['plan']): void {
    store.workflows.insertBatch(batch)
    for (const tc of batch.checkpoint.turns) {
      const step = plan.definition.nodes.get(tc.step)!.step
      if (step.mode === 'input') {
        store.workflows.put({
          assignmentId: batch.assignmentId,
          step: tc.step,
          round: tc.round,
          binding: null,
          output: null,
          decision: null,
          review: 'none',
          routed: false,
          updatedAt: this.now(),
        })
      }
    }
  }

  /** Return the active `BatchRecord` for `run`, backfilling legacy v12 single-turn non-managed runs on first write/drive. */
  private ensureActiveBatch(run: Run): BatchRecord {
    const { store } = this.host
    const existing = store.workflows.activeBatch(run.assignmentId)
    if (existing) return existing
    if (
      run.state.status.kind !== 'running'
      || run.state.batch.length !== 1
      || run.state.received.length !== 0
      || batchUsesGit(run.plan, run.state.batch)
    ) {
      throw new WorkflowCorruptError(`Missing active workflow_batches row for assignment "${run.assignmentId}"`)
    }
    const turn = run.state.batch[0]!
    if (store.workflows.batch(run.assignmentId, turn.round) !== undefined) {
      throw new WorkflowCorruptError(`Historical workflow_batches row exists for active batch ${run.assignmentId}#${turn.round}`)
    }
    const step = run.plan.definition.nodes.get(turn.step)!.step
    const attempt = store.workflows.attempt(run.assignmentId, turn.round)
    let phase: TurnPhase
    if (step.mode === 'input') {
      phase = 'input'
      if (!attempt) {
        store.workflows.put({
          assignmentId: run.assignmentId,
          step: turn.step,
          round: turn.round,
          binding: null,
          output: null,
          decision: null,
          review: 'none',
          routed: false,
          updatedAt: this.now(),
        })
      }
    } else if (run.phase === 'review') {
      phase = 'review'
    } else if (run.phase === 'submitted') {
      phase = 'submitted'
    } else if (run.phase === 'executing') {
      phase = attempt?.output ? 'submitted' : 'executing'
    } else {
      phase = 'queued'
    }
    const record: BatchRecord = {
      assignmentId: run.assignmentId,
      firstRound: turn.round,
      id: randomUUID(),
      checkpoint: {
        version: 1,
        turns: [{ step: turn.step, round: turn.round, phase, audit: null }],
        git: { kind: 'none' },
        dropRound: null,
        delivery: null,
      },
      resolution: 'active',
      cleanupPending: false,
    }
    store.workflows.insertBatch(record)
    return record
  }

  private readRun(ticketId: string, assignmentId: string): Run | undefined {
    const run = this.host.store.workflows.get(assignmentId)
    if (run && run.ticketId !== ticketId) throw new WorkflowCorruptError(`Workflow run ${assignmentId}: ticket binding does not match ${ticketId}`)
    return run
  }

  private terminalReportDue(run: Run, ticket: Ticket): boolean {
    const latest = latestAssignment(ticket)
    return (run.phase === 'blocked' || run.phase === 'failed' || run.phase === 'limited' || run.phase === 'expired')
      && liveTicket(ticket) && latest?.id === run.assignmentId && latest.state !== 'ended' && !waitsForPerson(ticket)
  }

  private checkAuthorization(ticketId: string, assignmentId: string): boolean {
    try { this.host.authorize(ticketId); return true }
    catch (error) {
      if (this.handleAuthorizationFailure(ticketId, assignmentId, error)) return false
      throw error
    }
  }

  private handleAuthorizationFailure(ticketId: string, assignmentId: string, error: unknown): boolean {
    if (error instanceof WorkflowCorruptError) {
      this.isolateCorrupt(ticketId, assignmentId, error)
      return true
    }
    if (!(error instanceof WorkflowLibraryError)) return false
    const { store } = this.host
    try {
      const batch = store.workflows.activeBatch(assignmentId)
      // Pin the refusal across reapproval or restart, but let an in-flight ref CAS finish.
      if (batch?.checkpoint.git.kind === 'publishing' && this.publishers.has(assignmentId)) {
        store.atomic(() => {
          const run = this.readRun(ticketId, assignmentId)
          if (run && isLivePhase(run.phase) && run.error === null) {
            store.workflows.save({ ...run, error: error.message }, run.revision)
          }
        })
        return true
      }
      this.terminateRun(ticketId, assignmentId, 'blocked', batch?.checkpoint.git.kind === 'publishing' ? 'inspect' : 'discarded',
        error.message, batch?.checkpoint.dropRound ?? undefined)
    } catch (cause) {
      if (!(cause instanceof WorkflowCorruptError)) throw cause
      this.isolateCorrupt(ticketId, assignmentId, cause)
    }
    return true
  }

  private async drive(ticketId: string, assignmentId: string): Promise<void> {
    if (this.host.closing()) return
    const { store } = this.host
    const ticket = store.tickets.get(ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || !latest || latest.id !== assignmentId || latest.state === 'ended') return

    let run: Run | undefined
    try {
      run = this.readRun(ticketId, assignmentId)
      if (!run && store.workflows.isBound(ticketId)) {
        if (!store.workflows.plan(ticketId)) throw new WorkflowCorruptError(`Workflow ticket ${ticketId}: missing plan binding`)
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

    // Terminal blocked/failed/limited/expired runs do not re-run on ordinary follow-ups; refresh report if human input lifted waitsForPerson.
    if (this.terminalReportDue(run, ticket)) {
      const state = run.phase === 'failed' ? 'failed' as const : 'blocked' as const
      const summary = run.error ?? `Workflow ${run.phase}; explicit retry is required.`
      store.atomic(() => {
        const fresh = store.tickets.get(ticketId)
        if (fresh && this.terminalReportDue(run!, fresh)) this.host.engine.report(ticketId, { state, summary })
      })
      return
    }
    if (!isLivePhase(run.phase) || !this.checkAuthorization(ticketId, assignmentId)) return

    this.armDeadline(ticketId, assignmentId, run.deadline)

    // Ensure Engine knows the assignment has started and the active BatchRecord exists.
    let batch: BatchRecord | undefined
    try {
      batch = store.atomic(() => {
        const t = store.tickets.get(ticketId)
        const a = t && latestAssignment(t)
        const r = this.readRun(ticketId, assignmentId)
        if (!t || !liveTicket(t) || a?.id !== assignmentId || a.state === 'ended' || !r || !isLivePhase(r.phase)) return undefined
        if (a.state === 'pending') {
          this.host.engine.assignmentStarted(ticketId, assignmentId)
        }
        return this.ensureActiveBatch(r)
      })
    } catch (error) {
      if (error instanceof WorkflowCorruptError) {
        this.isolateCorrupt(ticketId, assignmentId, error)
        return
      }
      throw error
    }
    if (!batch) return

    // 1. Frozen dropped batch: finish settling trigger turn, then finalize dropped run.
    if (batch.checkpoint.dropRound !== null) {
      const dropTurn = batch.checkpoint.turns.find(t => t.round === batch!.checkpoint.dropRound)
      if (!dropTurn) {
        this.isolateCorrupt(ticketId, assignmentId, new WorkflowCorruptError(`dropRound ${batch.checkpoint.dropRound} not found in batch`))
        return
      }
      if (dropTurn.phase === 'submitted') {
        this.startTurnSettling(ticketId, assignmentId, batch.id, dropTurn)
        return
      }
      if (dropTurn.phase === 'ready') {
        store.atomic(() => {
          const t = store.tickets.get(ticketId)
          const a = t && latestAssignment(t)
          const r = this.readRun(ticketId, assignmentId)
          const b = store.workflows.activeBatch(assignmentId)
          const att = store.workflows.attempt(assignmentId, dropTurn.round)
          if (!t || !liveTicket(t) || a?.id !== assignmentId || !r || !isLivePhase(r.phase) || !b || b.id !== batch!.id || !att) return
          this.finalizeDroppedInTx(t, r, b, att)
        })
      }
      return
    }

    // 2. Register non-blocking per-turn settle/audit tasks for every `submitted` turn (runs even while paused).
    for (const tc of batch.checkpoint.turns) {
      if (tc.phase === 'submitted') {
        this.startTurnSettling(ticketId, assignmentId, batch.id, tc)
      }
    }

    // 3. If every turn in the batch is `ready`, run batch integration/publication/settlement (runs even while paused).
    if (batch.checkpoint.turns.every(t => t.phase === 'ready')) {
      await this.settleCompletedBatch(ticketId, assignmentId, batch.id)
      return
    }

    // 4. Deliver pending follow-up inputs if an executing turn is available (blocked when paused).
    const refreshedTicket = store.tickets.get(ticketId)
    if (refreshedTicket?.undelivered.length && batch.checkpoint.turns.some(t => t.phase === 'executing')) {
      if (!this.host.paused()) {
        await this.deliverPending(ticketId, assignmentId, batch.id)
      }
    }

    // 5. Enqueue at most ONE queued model turn into the shared `launch` queue (after previous stop cleanup).
    const freshBatch = store.workflows.activeBatch(assignmentId)
    if (!freshBatch || freshBatch.id !== batch.id || freshBatch.checkpoint.dropRound !== null) return

    if (freshBatch.checkpoint.turns.some(t => t.phase === 'queued')) {
      if (this.host.paused()) throw new Later('Processing is paused')
      await this.waitStopping(ticketId)
      if (this.host.closing()) return
      if (this.host.paused()) throw new Later('Processing is paused')

      const currentTicket = store.tickets.get(ticketId)
      const workspace = currentTicket?.execution?.directory ?? ''
      const workspaceExists = workspace ? await stat(workspace).then(() => true, () => false) : false

      store.atomic(() => {
        const b = store.workflows.activeBatch(assignmentId)
        if (!b || b.id !== batch!.id || b.checkpoint.dropRound !== null) return
        const hasStarting = b.checkpoint.turns.some(t => t.phase === 'starting')
        const waitingForFirstSetup = hasStarting && (b.checkpoint.git.kind === 'needs_base' || !workspaceExists)
        if (waitingForFirstSetup) return
        if (this.hasPendingBatchLaunch(assignmentId, b) || !this.checkAuthorization(ticketId, assignmentId)) return
        this.enqueueNextQueuedSibling(ticketId, assignmentId, b)
      })
    }

    // 6. Announce waiting human turn ONLY when all machine work is completely quiet and no queued/starting/executing/submitted turn remains.
    store.atomic(() => {
      const t = store.tickets.get(ticketId)
      const a = t && latestAssignment(t)
      const r = this.readRun(ticketId, assignmentId)
      const b = store.workflows.activeBatch(assignmentId)
      if (!t || !liveTicket(t) || a?.id !== assignmentId || a.state === 'ended' || !r || !isLivePhase(r.phase) || !b || b.id !== batch!.id) return
      if (b.checkpoint.dropRound !== null) return
      const hasMachineWork = b.checkpoint.turns.some(tc =>
        tc.phase === 'queued' || tc.phase === 'starting' || tc.phase === 'executing' || tc.phase === 'submitted',
      )
      if (hasMachineWork) return
      const pendingHuman = b.checkpoint.turns.find(tc => tc.phase === 'input' || tc.phase === 'review')
      if (!pendingHuman || !this.checkAuthorization(ticketId, assignmentId)) return
      this.announceWaitingTurnInTx(t, a, r, pendingHuman)
    })
  }

  private hasPendingBatchLaunch(assignmentId: string, batch: BatchRecord): boolean {
    for (const tc of batch.checkpoint.turns) {
      if (tc.phase !== 'queued') continue
      const key = workflowSessionId(assignmentId, tc.step, tc.round)
      if (this.host.effects.pending('launch', key)) return true
    }
    return false
  }

  private enqueueNextQueuedSibling(ticketId: string, assignmentId: string, batch: BatchRecord): void {
    if (batch.checkpoint.dropRound !== null) return
    if (this.hasPendingBatchLaunch(assignmentId, batch)) return
    const nextQueued = batch.checkpoint.turns.find(tc => tc.phase === 'queued')
    if (!nextQueued) return
    const key = workflowSessionId(assignmentId, nextQueued.step, nextQueued.round)
    this.host.effects.enqueue('launch', key, {
      ticketId,
      assignmentId,
      batchId: batch.id,
      turn: { step: nextQueued.step, round: nextQueued.round },
    })
  }

  private announceWaitingTurnInTx(ticket: Ticket, assignment: Assignment, run: Run, turn: TurnCheckpoint): void {
    const node = run.plan.definition.nodes.get(turn.step)!
    const { step } = node
    if (turn.phase === 'input') {
      const question = this.formatInputQuestion(step)
      if (ticket.attention?.question === question && assignment.report?.state === 'waiting') return
      const summary = `Workflow step "${step.name}" (${step.id}, round ${turn.round}) awaits human input.`
      const updated = this.host.engine.report(ticket.id, { state: 'waiting', summary, question })
      this.host.engine.turnEnded(ticket.id, run.assignmentId)
      this.relayReport(updated, `wf:${run.assignmentId}:${turn.round}:input`, { state: 'waiting', summary, question })
      return
    }
    if (turn.phase === 'review') {
      const attempt = this.host.store.workflows.attempt(run.assignmentId, turn.round)
      if (!attempt?.output) return
      const question = this.formatReviewQuestion(step, attempt.output, node.routes)
      if (ticket.attention?.question === question && assignment.report?.state === 'waiting') return
      const summary = `Workflow step "${step.name}" (${step.id}, round ${turn.round}) awaits human review.`
      const updated = this.host.engine.report(ticket.id, { state: 'waiting', summary, question })
      this.host.engine.turnEnded(ticket.id, run.assignmentId)
      this.relayReport(updated, `wf:${run.assignmentId}:${turn.round}:review`, { state: 'waiting', summary, question })
    }
  }

  private updateAttentionAfterDecisionInTx(ticket: Ticket, run: Run, batch: BatchRecord, settledTurn: TurnCheckpoint): void {
    const hasMachineWork = batch.checkpoint.turns.some(tc =>
      tc.phase === 'queued' || tc.phase === 'starting' || tc.phase === 'executing' || tc.phase === 'submitted',
    )
    if (hasMachineWork) {
      if (ticket.attention) {
        const progress = `Workflow step "${settledTurn.step}" (round ${settledTurn.round}) confirmed; waiting for sibling step(s).`
        this.host.engine.report(ticket.id, { state: 'progress', summary: progress, question: null })
      }
      return
    }
    const nextHuman = batch.checkpoint.turns.find(tc => tc.phase === 'input' || tc.phase === 'review')
    const latest = latestAssignment(ticket)
    if (nextHuman && latest) {
      this.announceWaitingTurnInTx(ticket, latest, run, nextHuman)
    }
  }

  private readLaunchableTurn(
    ticketId: string,
    assignmentId: string,
    batchId: string,
    turn: Turn,
  ): { ticket: Ticket; run: Run; batch: BatchRecord; turnIdx: number } | undefined | 'corrupt' {
    const { store } = this.host
    const ticket = store.tickets.get(ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || latest.state === 'ended') return undefined
    let run: Run | undefined
    let batch: BatchRecord | undefined
    try {
      run = this.readRun(ticketId, assignmentId)
      batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(assignmentId) : undefined
    } catch (error) {
      if (error instanceof WorkflowCorruptError) {
        this.isolateCorrupt(ticketId, assignmentId, error)
        return 'corrupt'
      }
      throw error
    }
    if (!run || !isLivePhase(run.phase) || !batch || batch.id !== batchId) return undefined
    if (run.deadline !== null && this.now() >= run.deadline) return undefined
    if (batch.checkpoint.dropRound !== null) return undefined
    const turnIdx = batch.checkpoint.turns.findIndex(item => item.step === turn.step && item.round === turn.round)
    if (turnIdx < 0 || batch.checkpoint.turns[turnIdx]!.phase !== 'queued') return undefined
    if (!this.checkAuthorization(ticketId, assignmentId)) return undefined
    return { ticket, run, batch, turnIdx }
  }

  private revertTurnToQueued(assignmentId: string, batchId: string, turn: Turn): void {
    try {
      this.host.store.atomic(() => {
        const r = this.host.store.workflows.get(assignmentId)
        const b = this.host.store.workflows.activeBatch(assignmentId)
        if (!r || !isLivePhase(r.phase) || !b || b.id !== batchId) return
        const idx = b.checkpoint.turns.findIndex(t => t.step === turn.step && t.round === turn.round)
        if (idx < 0) return
        const phase = b.checkpoint.turns[idx]!.phase
        if (phase !== 'starting' && phase !== 'executing') return
        const nextTurns = b.checkpoint.turns.map((t, i) => i === idx ? { ...t, phase: 'queued' as const } : t)
        const nextBatch: BatchRecord = { ...b, checkpoint: { ...b.checkpoint, turns: nextTurns } }
        this.host.store.workflows.saveBatch(nextBatch, 'active')
        this.host.store.workflows.save({ ...r, phase: aggregateRunPhase(nextTurns, b.checkpoint.dropRound) }, r.revision)
      })
    } catch {
      // Ignore rollback conflict during shutdown/pause.
    }
  }

  private startTurnSettling(ticketId: string, assignmentId: string, batchId: string, turn: TurnCheckpoint): void {
    const sessionId = workflowSessionId(assignmentId, turn.step, turn.round)
    if (this.settlingTasks.has(sessionId)) return
    const task = this.trackWriter(assignmentId, () =>
      this.settleSubmittedTurn(ticketId, assignmentId, batchId, { step: turn.step, round: turn.round }),
    )
      .catch(error => {
        if (this.host.closing() || error instanceof Later) return
        this.failRun(
          ticketId,
          assignmentId,
          `Failed settling step "${turn.step}" (round ${turn.round}): ${error instanceof Error ? error.message : String(error)}`,
          turn.round,
        )
      })
      .finally(() => {
        if (this.settlingTasks.get(sessionId) === task) this.settlingTasks.delete(sessionId)
      })
    this.settlingTasks.set(sessionId, task)
    void this.trackTask(task)
  }

  private async settleSubmittedTurn(ticketId: string, assignmentId: string, batchId: string, turn: Turn): Promise<void> {
    const { store } = this.host
    const sessionId = workflowSessionId(assignmentId, turn.step, turn.round)
    let run: Run | undefined
    let batch: BatchRecord | undefined
    let attempt: Attempt | undefined
    try {
      run = store.workflows.get(assignmentId)
      batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(assignmentId) : undefined
      attempt = store.workflows.attempt(assignmentId, turn.round)
    } catch (error) {
      if (error instanceof WorkflowCorruptError) {
        this.isolateCorrupt(ticketId, assignmentId, error)
        return
      }
      throw error
    }
    if (!run || !batch || batch.id !== batchId) return
    if (batch.checkpoint.dropRound !== null && batch.checkpoint.dropRound !== turn.round) return
    const tc = batch.checkpoint.turns.find(t => t.step === turn.step && t.round === turn.round)
    if (!tc || tc.phase !== 'submitted') return
    if (!attempt || !attempt.output) {
      this.isolateCorrupt(ticketId, assignmentId, new WorkflowCorruptError(`Submitted step ${turn.step}#${turn.round} is missing output`))
      return
    }
    const signal = this.turnSignalFor(assignmentId, sessionId)

    // 1. Wait bounded for the submitted session to become idle and stop all residual background tasks.
    if (attempt.binding) {
      const agent = this.host.context.agents.get(sessionId as SessionId)
      if (agent && agent.status !== 'idle') {
        const settled = await until(agent.whenIdle(), signal, this.submittedWaitMs)
        if (this.host.closing()) throw new Later('dsh-superagent is stopping')
        if (signal.aborted) {
          // Do not release `liveSlots` early while the agent may still be running; `cleanupSessions` or `agent/status` idle will release it.
          return
        }
        if (settled === false) {
          agent.cancel({ kind: 'user' }, { keepInbox: false })
          let cancelBgErr: unknown
          const cancelBgOk = await until(
            stopBackground(this.host.context, sessionId, 'Submitted step timed out waiting for idle', false)
              .then(() => true, (err: unknown) => { cancelBgErr = err; return false }),
            undefined,
            SHUTDOWN_STOP_MS,
          )
          const idleAfterCancel = await until(agent.whenIdle(), undefined, SHUTDOWN_STOP_MS)
          const postCancelAgent = this.host.context.agents.get(sessionId as SessionId)
          if (idleAfterCancel !== false && (!postCancelAgent || postCancelAgent.status === 'idle') && cancelBgOk !== false && cancelBgErr === undefined) {
            if (this.liveSlots.delete(sessionId)) this.host.effects.kick()
          } else {
            this.options.health?.set({
              state: 'error',
              detail: `Submitted step "${turn.step}" (round ${turn.round}) did not settle after cancel; keeping model slot held until quiet`,
              at: new Date(this.now()).toISOString(),
            })
          }
          this.failRun(
            ticketId,
            assignmentId,
            `Submitted step "${turn.step}" (round ${turn.round}) did not become idle within ${this.submittedWaitMs}ms; inspect residual background tasks before retrying.`,
            turn.round,
          )
          return
        }
      }

      let bgError: unknown
      const bgStopped = await until(
        stopBackground(this.host.context, sessionId, 'Workflow step submitted', false)
          .then(() => true, (err: unknown) => { bgError = err; return false }),
        signal,
        this.submittedWaitMs,
      )
      if (this.host.closing()) throw new Later('dsh-superagent is stopping')
      if (signal.aborted) {
        // Leave slot release to `cleanupSessions` or `agent/status` idle.
        return
      }
      if (bgStopped === false || bgError !== undefined) {
        const detail = bgError !== undefined
          ? `Failed stopping background work for "${turn.step}" (round ${turn.round}): ${String(bgError)}`
          : `Submitted step "${turn.step}" (round ${turn.round}) timed out stopping residual background tasks; inspect workspace before retrying.`
        this.options.health?.set({ state: 'error', detail, at: new Date(this.now()).toISOString() })
        // Do not release `liveSlots` while background work may still be running; `failRun -> cleanupSessions` will release once truly quiet.
        this.failRun(ticketId, assignmentId, detail, turn.round)
        return
      }

      // Re-verify agent stayed idle after background work stopped (a finishing job must not leave an active writer).
      const afterAgent = this.host.context.agents.get(sessionId as SessionId)
      if (afterAgent && afterAgent.status !== 'idle') {
        // Agent is still running -> keep slot held until `failRun -> cleanupSessions` stops it and confirms idle.
        this.failRun(
          ticketId,
          assignmentId,
          `Submitted step "${turn.step}" (round ${turn.round}) resumed running after background cleanup; refusing to audit/publish.`,
          turn.round,
        )
        return
      }

      // Turn is completely quiet -> release its model worker slot immediately!
      this.liveSlots.delete(sessionId)
      this.host.effects.kick()
    }

    if (!this.checkAuthorization(ticketId, assignmentId)) return

    // 2. Audit isolated Git lane snapshot (if managed writable turn).
    const node = run.plan.definition.nodes.get(turn.step)!
    const managedWritable = batchUsesGit(run.plan, run.state.batch) && isWritableModelTurn(run.plan, turn.step)
    let audit: Audit | null = null
    let laneBatch: LaneBatch | undefined
    if (managedWritable) {
      if (batch.checkpoint.git.kind !== 'open') {
        this.blockRun(ticketId, assignmentId, `Workflow batch ${batchId} lost its open Git baseline before auditing "${turn.step}"#${turn.round}`, turn.round)
        return
      }
      laneBatch = { assignmentId, firstRound: batch.firstRound, id: batch.id, origin: batch.checkpoint.git.origin }
      try {
        audit = await this.lanes.seal(laneBatch, turn, node.step.options?.allowed_paths, signal)
      } catch (error) {
        if (this.host.closing()) throw new Later('dsh-superagent is stopping')
        if (signal.aborted) return
        if (error instanceof LaneError) {
          if (error.kind === 'git') {
            this.failRun(ticketId, assignmentId, error.message, turn.round)
          } else {
            this.blockRun(ticketId, assignmentId, error.message, turn.round)
          }
          return
        }
        throw error
      }
    }

    // 3. Persist audit & advance turn state atomically (merging against latest revision if siblings progressed concurrently).
    let shouldRemoveWorktree = false
    let settledSynchronously = false
    try {
      store.atomic(() => {
        const ticket = store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        const freshRun = store.workflows.get(assignmentId)
        const freshBatch = freshRun && isLivePhase(freshRun.phase) ? store.workflows.activeBatch(assignmentId) : undefined
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !freshRun || !freshBatch || freshBatch.id !== batchId) return
        if (freshRun.deadline !== null && this.now() >= freshRun.deadline) return
        const idx = freshBatch.checkpoint.turns.findIndex(t => t.step === turn.step && t.round === turn.round)
        if (idx < 0 || freshBatch.checkpoint.turns[idx]!.phase !== 'submitted') return
        const freshAttempt = store.workflows.attempt(assignmentId, turn.round)
        if (!freshAttempt || !freshAttempt.output) return

        // If a sibling triggered a drop while we were settling, discard our result unless we ARE the drop turn.
        if (freshBatch.checkpoint.dropRound !== null && freshBatch.checkpoint.dropRound !== turn.round) return

        if (!this.checkAuthorization(ticketId, assignmentId)) return
        shouldRemoveWorktree = managedWritable && audit !== null

        if (node.step.mode === 'review') {
          store.workflows.put({ ...freshAttempt, review: 'pending', updatedAt: this.now() })
          const nextTurns = freshBatch.checkpoint.turns.map((item, i) =>
            i === idx ? { ...item, phase: 'review' as const, audit } : item,
          )
          const nextBatch: BatchRecord = { ...freshBatch, checkpoint: { ...freshBatch.checkpoint, turns: nextTurns } }
          store.workflows.saveBatch(nextBatch, 'active')
          store.workflows.save({ ...freshRun, phase: aggregateRunPhase(nextTurns, freshBatch.checkpoint.dropRound), error: null }, freshRun.revision)
          this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
          return
        }

        // Auto step: mark turn `ready`.
        const nextTurns = freshBatch.checkpoint.turns.map((item, i) =>
          i === idx ? { ...item, phase: 'ready' as const, audit } : item,
        )
        const nextBatch: BatchRecord = { ...freshBatch, checkpoint: { ...freshBatch.checkpoint, turns: nextTurns } }

        // If we are the drop trigger turn, finalize dropped immediately in this tx!
        if (freshBatch.checkpoint.dropRound === turn.round) {
          this.finalizeDroppedInTx(ticket, freshRun, nextBatch, freshAttempt)
          settledSynchronously = true
          return
        }

        const report: RouterReport = freshAttempt.output.outcome === undefined
          ? { step: turn.step, round: turn.round }
          : { step: turn.step, round: turn.round, label: freshAttempt.output.outcome }
        const allReady = nextTurns.every(t => t.phase === 'ready')

        if (!allReady) {
          // Non-last turn: advance partial `received` and continue waiting for brothers.
          const tr = advance(freshRun.plan.definition, freshRun.state, { kind: 'reported', report })
          if (!tr.ok) {
            throw new WorkflowCorruptError(`Router refused partial report for ${turn.step}#${turn.round}: ${tr.reason}`)
          }
          store.workflows.saveBatch(nextBatch, 'active')
          store.workflows.save({ ...freshRun, phase: aggregateRunPhase(nextTurns, null), state: tr.state, error: null }, freshRun.revision)
          this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
          return
        }

        // Last turn in batch is ready: if no Git publish is needed, settle synchronously right here; otherwise hand to `settleCompletedBatch`.
        const preview = advance(freshRun.plan.definition, freshRun.state, { kind: 'reported', report })
        if (!preview.ok) {
          throw new WorkflowCorruptError(`Router refused final report for ${turn.step}#${turn.round}: ${preview.reason}`)
        }
        if (!this.batchNeedsGitPublish(nextBatch, preview.state, ticket)) {
          this.commitSettledBatchInTx(ticket, freshRun, nextBatch, report, undefined)
          settledSynchronously = true
          return
        }

        store.workflows.saveBatch(nextBatch, 'active')
        store.workflows.save({ ...freshRun, phase: aggregateRunPhase(nextTurns, null), error: null }, freshRun.revision)
        this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) {
        // Re-enqueue so the latest revision picks it up cleanly.
        this.host.effects.enqueue('workflow', assignmentId, { ticketId, assignmentId })
        return
      }
      if (error instanceof WorkflowCorruptError) {
        this.isolateCorrupt(ticketId, assignmentId, error)
        return
      }
      throw error
    }

    // Free this turn's lane worktree immediately once its audited ref is recorded (unless full batch cleanup already runs).
    if (shouldRemoveWorktree && laneBatch && !settledSynchronously) {
      await this.lanes.removeTurn(laneBatch, turn, AbortSignal.timeout(CLEANUP_TIMEOUT_MS)).catch(() => {})
    }
  }

  private batchNeedsGitPublish(batch: BatchRecord, previewState: State, ticket: Ticket): boolean {
    if (batch.checkpoint.git.kind === 'none') return false
    if (previewState.status.kind !== 'running' && previewState.status.kind !== 'done') return false
    if (previewState.status.kind === 'done') {
      const hasUnhandledHuman = ticket.undelivered.some(id => fromPerson(ticket.inputs.find(item => item.id === id)))
      if (hasUnhandledHuman) return false
    }
    return batch.checkpoint.turns.some(tc =>
      tc.audit?.kind === 'commit' && previewState.completed.get(tc.step)?.round === tc.round,
    )
  }

  /** Integrate, publish (at most once with CAS & B/T observation), and atomically settle a fully-ready batch. */
  private async settleCompletedBatch(ticketId: string, assignmentId: string, batchId: string): Promise<void> {
    const existingOwn = this.publishers.get(assignmentId)
    if (existingOwn) {
      await existingOwn
      return
    }
    const existingTicketPub = this.ticketPublishers.get(ticketId)
    if (existingTicketPub) {
      await existingTicketPub.catch(() => {})
      if (this.host.closing()) throw new Later('dsh-superagent is stopping')
      // Re-check deduplication after awaiting an older assignment's publisher on the same ticket.
      const afterWait = this.publishers.get(assignmentId)
      if (afterWait) {
        await afterWait
        return
      }
    }
    const work = this.trackWriter(assignmentId, () => this.runBatchPublication(ticketId, assignmentId, batchId))
      .catch((error: unknown) => {
        if (!this.handleAuthorizationFailure(ticketId, assignmentId, error)) throw error
      })
      .finally(() => {
        if (this.publishers.get(assignmentId) === work) this.publishers.delete(assignmentId)
        if (this.ticketPublishers.get(ticketId) === work) this.ticketPublishers.delete(ticketId)
        this.wakeDeferredLaunches(ticketId)
      })
    this.publishers.set(assignmentId, work)
    this.ticketPublishers.set(ticketId, work)
    await work
  }

  private async runBatchPublication(ticketId: string, assignmentId: string, batchId: string): Promise<void> {
    const { store } = this.host
    const loadFresh = () => {
      const ticket = store.tickets.get(ticketId)
      const latest = ticket && latestAssignment(ticket)
      const run = store.workflows.get(assignmentId)
      const batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(assignmentId) : undefined
      if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || latest.state === 'ended' || !run || !isLivePhase(run.phase) || !batch || batch.id !== batchId) {
        return undefined
      }
      if (batch.checkpoint.dropRound !== null || !batch.checkpoint.turns.every(t => t.phase === 'ready')) return undefined
      return { ticket, run, batch }
    }

    let snap: ReturnType<typeof loadFresh>
    try { snap = loadFresh() }
    catch (error) {
      if (error instanceof WorkflowCorruptError) { this.isolateCorrupt(ticketId, assignmentId, error); return }
      throw error
    }
    if (!snap || !this.checkAuthorization(ticketId, assignmentId)) return

    const lastReport = this.reconstructLastReport(snap.run, snap.batch)
    if (!lastReport) {
      this.isolateCorrupt(ticketId, assignmentId, new WorkflowCorruptError(`Cannot uniquely reconstruct final batch report for ${assignmentId}#${snap.batch.firstRound}`))
      return
    }
    const preview = advance(snap.run.plan.definition, snap.run.state, { kind: 'reported', report: lastReport })
    if (!preview.ok) {
      this.isolateCorrupt(ticketId, assignmentId, new WorkflowCorruptError(`Router refused final batch preview: ${preview.reason}`))
      return
    }

    const signal = this.signalFor(assignmentId)

    // Case A: No Git publication needed (or non-publishable terminal outcome) -> settle directly.
    if (!this.batchNeedsGitPublish(snap.batch, preview.state, snap.ticket)) {
      store.atomic(() => {
        const cur = loadFresh()
        if (!cur) return
        this.commitSettledBatchInTx(cur.ticket, cur.run, cur.batch, lastReport, undefined)
      })
      return
    }

    const gitState = snap.batch.checkpoint.git
    if (gitState.kind === 'none' || gitState.kind === 'needs_base') {
      this.isolateCorrupt(ticketId, assignmentId, new WorkflowCorruptError(`Expected open/prepared/publishing Git state for batch ${batchId}`))
      return
    }

    const laneBatch: LaneBatch = {
      assignmentId,
      firstRound: snap.batch.firstRound,
      id: snap.batch.id,
      origin: gitState.origin,
    }

    // Case B: `open` -> trial-integrate selected commits in declaration order in isolated worktree, then pin `prepared(B, T)`.
    let targetOid: string | undefined = gitState.kind === 'prepared' || gitState.kind === 'publishing' ? gitState.target : undefined
    if (gitState.kind === 'open') {
      const ordered: LaneResult[] = snap.batch.checkpoint.turns
        .filter(tc => tc.audit?.kind === 'commit' && preview.state.completed.get(tc.step)?.round === tc.round)
        .map(tc => ({ step: tc.step, round: tc.round, audit: tc.audit! }))

      let integrated: string | null
      try {
        integrated = await this.lanes.integrate(laneBatch, ordered, signal)
      } catch (error) {
        if (this.host.closing()) throw new Later('dsh-superagent is stopping')
        if (signal.aborted) return
        if (error instanceof LaneError) {
          if (error.kind === 'git') this.failRun(ticketId, assignmentId, error.message)
          else this.blockRun(ticketId, assignmentId, error.message)
          return
        }
        throw error
      }

      if (integrated === null) {
        // Net diff is empty -> settle without touching ticket checkout.
        store.atomic(() => {
          const cur = loadFresh()
          if (!cur || !this.checkAuthorization(ticketId, assignmentId)) return
          this.commitSettledBatchInTx(cur.ticket, cur.run, cur.batch, lastReport, undefined)
        })
        return
      }
      targetOid = integrated

      const savedPrepared = store.atomic(() => {
        const cur = loadFresh()
        if (!cur || !this.checkAuthorization(ticketId, assignmentId)) return false
        if (cur.run.deadline !== null && this.now() >= cur.run.deadline) return false
        if (cur.batch.checkpoint.git.kind !== 'open') return false
        if (preview.state.status.kind === 'done' && this.hasUnhandledHuman(cur.ticket)) {
          this.blockUnhandledHumanBeforePublishInTx(cur.ticket, cur.run, cur.batch)
          return false
        }
        const nextBatch: BatchRecord = {
          ...cur.batch,
          checkpoint: {
            ...cur.batch.checkpoint,
            git: { kind: 'prepared', origin: laneBatch.origin, target: targetOid! },
          },
        }
        store.workflows.saveBatch(nextBatch, 'active')
        store.workflows.save({ ...cur.run, error: null }, cur.run.revision)
        return true
      })
      if (!savedPrepared) return
    }

    if (!targetOid) return

    // Reload fresh state before `prepared -> publishing`.
    snap = loadFresh()
    if (!snap) return
    const currentGit = snap.batch.checkpoint.git

    if (currentGit.kind === 'prepared') {
      if (snap.run.deadline !== null && this.now() >= snap.run.deadline) {
        await this.expireRun(ticketId, assignmentId)
        return
      }
      if (preview.state.status.kind === 'done' && this.hasUnhandledHuman(snap.ticket)) {
        store.atomic(() => {
          const cur = loadFresh()
          if (cur) this.blockUnhandledHumanBeforePublishInTx(cur.ticket, cur.run, cur.batch)
        })
        return
      }

      const obs = await this.lanes.observe(laneBatch, targetOid, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
      if (obs.kind === 'target') {
        // Already published cleanly: record it in SQLite, and never re-publish.
        const blocked = store.atomic(() => {
          const cur = loadFresh()
          if (!cur) return
          const closed = this.closeUnauthorizedPublication(cur.ticket, cur.run, cur.batch, targetOid!)
          if (!closed) this.commitSettledBatchInTx(cur.ticket, cur.run, cur.batch, lastReport, targetOid)
          return closed
        })
        if (blocked) await this.cleanupBatchRecord(blocked, snap.ticket.execution?.directory ?? '')
        return
      }
      if (obs.kind !== 'base') {
        const detail = obs.kind === 'staged_target'
          ? `Ticket workspace unexpectedly matches staged target ${targetOid} before entering publishing; manual inspection required.`
          : `Ticket workspace diverged before publishing target ${targetOid}: ${obs.detail}`
        this.blockRunForInspect(ticketId, assignmentId, detail)
        return
      }

      // CAS `prepared -> publishing`.
      const enteredPublishing = store.atomic(() => {
        const cur = loadFresh()
        if (!cur || cur.batch.checkpoint.git.kind !== 'prepared' || !this.checkAuthorization(ticketId, assignmentId)) return false
        if (cur.run.deadline !== null && this.now() >= cur.run.deadline) return false
        if (preview.state.status.kind === 'done' && this.hasUnhandledHuman(cur.ticket)) {
          this.blockUnhandledHumanBeforePublishInTx(cur.ticket, cur.run, cur.batch)
          return false
        }
        const nextBatch: BatchRecord = {
          ...cur.batch,
          checkpoint: {
            ...cur.batch.checkpoint,
            git: { kind: 'publishing', origin: laneBatch.origin, target: targetOid! },
          },
        }
        store.workflows.saveBatch(nextBatch, 'active')
        store.workflows.save({ ...cur.run, error: null }, cur.run.revision)
        return true
      })
      if (!enteredPublishing) return
    }

    // Critical Section (`publishing`): use an INDEPENDENT bounded signal so user stop/cancel cannot interrupt mid-ref-CAS.
    const publishSignal = AbortSignal.timeout(PUBLISH_TIMEOUT_MS)
    let publishError: unknown
    try {
      await this.lanes.publish(laneBatch, targetOid, publishSignal)
    } catch (error) {
      publishError = error
    }

    // Always reconcile against actual ticket HEAD/index/working tree after publish attempt.
    const finalObs = await this.lanes.observe(laneBatch, targetOid, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
      .catch(err => ({ kind: 'diverged' as const, detail: `Failed observing ticket after publish: ${String(err)}`, paths: [] }))

    if (this.host.closing()) return

    if (finalObs.kind === 'target') {
      // Git commit `targetOid` IS published cleanly on the ticket checkout!
      let closedForCleanup: BatchRecord | undefined
      let ticketDir = ''
      store.atomic(() => {
        const t = store.tickets.get(ticketId)
        const a = t && latestAssignment(t)
        const r = store.workflows.get(assignmentId)
        const b = store.workflows.batch(assignmentId, laneBatch.firstRound)
        ticketDir = t?.execution?.directory ?? ''
        if (!t || !r || !b) return
        // If `stop()` ran while publishing, record the published fact without starting downstream or reviving ended ticket.
        if (!liveTicket(t) || a?.id !== assignmentId || a.state === 'ended' || !isLivePhase(r.phase)) {
          if (b.resolution === 'active' || b.resolution === 'inspect') {
            closedForCleanup = { ...b, resolution: 'applied' }
            store.workflows.saveBatch(closedForCleanup, b.resolution)
          }
          if (r.phase === 'aborted') {
            store.workflows.save({
              ...r,
              error: `${r.error ?? 'stopped'} (note: batch commit ${targetOid} was published to ticket checkout)`,
            }, r.revision)
          }
          return
        }
        // If deadline expired during publish, block noting that target WAS published; never roll back user checkout.
        if (r.deadline !== null && this.now() >= r.deadline) {
          const reason = `Workflow "${r.plan.id}" exceeded max_minutes while publishing; commit ${targetOid} was published to ticket checkout. Inspect before retrying.`
          closedForCleanup = { ...b, resolution: 'applied' }
          store.workflows.saveBatch(closedForCleanup, b.resolution)
          store.workflows.save({ ...r, phase: 'expired', error: reason }, r.revision)
          const updated = this.host.engine.report(ticketId, { state: 'blocked', summary: reason, question: null })
          this.host.sessions.relay(`wf:${assignmentId}:${b.firstRound}:expired-published`, resultRelay(updated, 'blocked', reason).text)
          store.afterCommit(() => { this.releaseRun(assignmentId, reason) })
          return
        }
        closedForCleanup = this.closeUnauthorizedPublication(t, r, b, targetOid)
        if (!closedForCleanup) this.commitSettledBatchInTx(t, r, b, lastReport, targetOid)
      })
      if (closedForCleanup) {
        await this.cleanupBatchRecord(closedForCleanup, ticketDir)
      }
      return
    }

    const current = this.readRun(ticketId, assignmentId)
    if (!current || !isLivePhase(current.phase)) return
    const refusal = this.publicationRefusal(current)
    if (finalObs.kind === 'base') {
      // Ticket checkout was NOT modified at all.
      const reason = refusal ?? (publishError instanceof Error ? publishError.message : 'Git publish did not advance ticket HEAD')
      if (!refusal && publishError instanceof LaneError && publishError.kind === 'git') {
        this.failRun(ticketId, assignmentId, reason)
      } else {
        this.blockRun(ticketId, assignmentId, reason)
      }
      return
    }

    // `staged_target` or `diverged`: preserve all evidence in `inspect` for human check; never auto-reset or overwrite!
    const detail = finalObs.kind === 'staged_target'
      ? `Git publish interrupted after staging target ${targetOid} before ref update (${publishError instanceof Error ? publishError.message : 'unknown error'}); inspect workspace before retrying.`
      : `Git publish left ticket workspace diverged (expected ${laneBatch.origin.base} or ${targetOid}): ${finalObs.detail}${finalObs.paths.length ? ` [${finalObs.paths.map(p => JSON.stringify(p)).join(', ')}]` : ''}`
    this.blockRunForInspect(ticketId, assignmentId, refusal ? `${refusal}; ${detail}` : detail)
  }

  /** Reconstruct the single ready-but-not-yet-received report for a fully ready batch. */
  private reconstructLastReport(run: Run, batch: BatchRecord): RouterReport | undefined {
    const receivedRounds = new Set(run.state.received.map(r => r.round))
    const missing = batch.checkpoint.turns.filter(tc => !receivedRounds.has(tc.round))
    if (missing.length !== 1) return undefined
    const tc = missing[0]!
    const node = run.plan.definition.nodes.get(tc.step)
    const attempt = this.host.store.workflows.attempt(run.assignmentId, tc.round)
    if (!node || !attempt) return undefined
    const label = effectiveAttemptOutcome(node.step, attempt)
    return label === undefined ? { step: tc.step, round: tc.round } : { step: tc.step, round: tc.round, label }
  }

  private hasUnhandledHuman(ticket: Ticket): boolean {
    return ticket.undelivered.some(id => fromPerson(ticket.inputs.find(item => item.id === id)))
  }

  private blockUnhandledHumanBeforePublishInTx(ticket: Ticket, run: Run, batch: BatchRecord): void {
    const reason = 'Workflow reached completion while unhandled human message(s) are pending; review the message(s) and retry explicitly.'
    const closedBatch: BatchRecord = { ...batch, resolution: 'discarded' }
    this.host.store.workflows.saveBatch(closedBatch, 'active')
    this.host.store.workflows.save({ ...run, phase: 'blocked', error: reason }, run.revision)
    const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary: reason, question: null })
    this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:unhandled-human`, resultRelay(updated, 'blocked', reason).text)
    const ticketDir = ticket.execution?.directory ?? ''
    this.host.store.afterCommit(() => {
      this.releaseRun(run.assignmentId)
      if (closedBatch.cleanupPending) {
        void this.trackTask(this.cleanupBatchRecord(closedBatch, ticketDir))
      }
    })
  }

  /**
   * Single deterministic final settlement transaction (must run inside `store.atomic`):
   * recomputes the final `advance`, guards unhandled human messages before `done`, marks consumed attempts `routed=true`,
   * closes the old `BatchRecord`, inserts the next `BatchRecord` (if running) or emits terminal Engine report + relay.
   */
  private commitSettledBatchInTx(
    ticket: Ticket,
    run: Run,
    batch: BatchRecord,
    lastReport: RouterReport,
    publishedTarget: string | undefined,
  ): void {
    const { store } = this.host
    const transition = advance(run.plan.definition, run.state, { kind: 'reported', report: lastReport })
    if (!transition.ok) {
      throw new WorkflowError(400, `Workflow router refused transition for "${lastReport.step}"#${lastReport.round}: ${transition.reason}`)
    }

    const ticketDir = ticket.execution?.directory ?? ''
    const nextStatus = transition.state.status

    if (nextStatus.kind === 'done' && this.hasUnhandledHuman(ticket)) {
      const reason = publishedTarget
        ? `Workflow published commit ${publishedTarget} to ticket checkout, but unhandled human message(s) arrived before completion; review the message(s) and retry explicitly.`
        : 'Workflow reached completion while unhandled human message(s) are pending; review the message(s) and retry explicitly.'
      const closedBatch: BatchRecord = { ...batch, resolution: publishedTarget ? 'applied' : 'discarded' }
      store.workflows.saveBatch(closedBatch, batch.resolution)
      store.workflows.save({ ...run, phase: 'blocked', state: run.state, error: reason }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary: reason, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:unhandled-human`, resultRelay(updated, 'blocked', reason).text)
      store.afterCommit(() => {
        this.releaseRun(run.assignmentId)
        if (closedBatch.cleanupPending) void this.trackTask(this.cleanupBatchRecord(closedBatch, ticketDir))
      })
      return
    }

    // Synchronize `attempt.routed = true` for all attempts consumed by this transition.
    const markAllRouted = nextStatus.kind === 'running' || nextStatus.kind === 'done' || nextStatus.kind === 'dropped'
    const batchAttempts: Attempt[] = []
    for (const tc of batch.checkpoint.turns) {
      const att = store.workflows.attempt(run.assignmentId, tc.round)
      if (!att) continue
      const inCompleted = transition.state.completed.get(tc.step)?.round === tc.round
      if (markAllRouted || inCompleted) {
        const updatedAtt: Attempt = { ...att, routed: true, updatedAt: this.now() }
        store.workflows.put(updatedAtt)
        batchAttempts.push(updatedAtt)
      } else {
        batchAttempts.push(att)
      }
    }

    const oldResolution: 'applied' | 'discarded' = (nextStatus.kind === 'running' || nextStatus.kind === 'done' || publishedTarget !== undefined)
      ? 'applied'
      : 'discarded'
    const closedBatch: BatchRecord = { ...batch, resolution: oldResolution }
    store.workflows.saveBatch(closedBatch, batch.resolution)

    if (nextStatus.kind === 'running') {
      const nextBatch = this.buildInitialBatch(run.assignmentId, run.plan, transition.state.batch)
      this.insertBatchAndInputs(store, nextBatch, run.plan)
      store.workflows.save({
        ...run,
        phase: aggregateRunPhase(nextBatch.checkpoint.turns, null),
        state: transition.state,
        error: null,
      }, run.revision)
      if (ticket.attention || run.phase === 'input' || run.phase === 'review') {
        const nextDesc = transition.state.batch.map(t => `"${t.step}"#${t.round}`).join(', ')
        const progress = `Batch settled; next step(s): ${nextDesc}.`
        this.host.engine.report(ticket.id, { state: 'progress', summary: progress, question: null })
      }
      this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: ticket.id, assignmentId: run.assignmentId })
      store.afterCommit(() => {
        if (closedBatch.cleanupPending) void this.trackTask(this.cleanupBatchRecord(closedBatch, ticketDir))
      })
      return
    }

    const summary = this.formatTerminalSummary(batchAttempts, nextStatus, run)
    if (nextStatus.kind === 'done') {
      store.workflows.save({ ...run, phase: 'done', state: transition.state, error: null }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'ready', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:done`, resultRelay(updated, 'ready', summary).text)
    } else if (nextStatus.kind === 'dropped') {
      store.workflows.save({ ...run, phase: 'dropped', state: transition.state, error: null }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'dropped', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:dropped`, resultRelay(updated, 'dropped', summary).text)
    } else if (nextStatus.kind === 'limited') {
      store.workflows.save({ ...run, phase: 'limited', state: transition.state, error: summary }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:limited`, resultRelay(updated, 'blocked', summary).text)
    } else if (nextStatus.kind === 'blocked') {
      store.workflows.save({ ...run, phase: 'blocked', state: transition.state, error: summary }, run.revision)
      const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary, question: null })
      this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:blocked`, resultRelay(updated, 'blocked', summary).text)
    } else {
      store.workflows.save({ ...run, phase: 'aborted', state: transition.state, error: summary }, run.revision)
    }
    store.afterCommit(() => {
      this.releaseRun(run.assignmentId)
      if (closedBatch.cleanupPending) void this.trackTask(this.cleanupBatchRecord(closedBatch, ticketDir))
    })
  }

  /**
   * Immediately finalize a dropped batch inside `store.atomic` using `advance(..., { kind: 'abort' })`
   * with status replaced by `{ kind: 'dropped' }` (preserving original `rounds`, `completed`, `backs` without fabricating sibling reports).
   */
  private finalizeDroppedInTx(ticket: Ticket, run: Run, batch: BatchRecord, triggerAttempt: Attempt): void {
    const { store } = this.host
    this.host.effects.cancel('workflow', run.assignmentId)
    this.cancelAssignmentLaunches(run.assignmentId)

    const aborted = advance(run.plan.definition, run.state, { kind: 'abort' })
    const droppedState: State = {
      ...(aborted.ok ? aborted.state : { ...run.state, batch: [], received: [] }),
      status: { kind: 'dropped' },
    }
    const routedTrigger: Attempt = { ...triggerAttempt, routed: true, updatedAt: this.now() }
    store.workflows.put(routedTrigger)

    const closedBatch: BatchRecord = { ...batch, resolution: 'discarded' }
    store.workflows.saveBatch(closedBatch, 'active')
    store.workflows.save({ ...run, phase: 'dropped', state: droppedState, error: null }, run.revision)

    const summary = this.formatTerminalSummary([routedTrigger], droppedState.status, run)
    const updated = this.host.engine.report(ticket.id, { state: 'dropped', summary, question: null })
    this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:dropped`, resultRelay(updated, 'dropped', summary).text)

    const sessionIds = store.workflows.sessions(run.assignmentId)
    const ticketDir = ticket.execution?.directory ?? ''
    store.afterCommit(() => {
      this.releaseRun(run.assignmentId, `Step "${triggerAttempt.step}" reported dropped`)
      this.trackStop(ticket.id, this.cleanupAfterStop(ticket.id, run.assignmentId, sessionIds, `Step "${triggerAttempt.step}" reported dropped`, closedBatch, ticketDir, false))
    })
  }

  private cancelSiblingLaunchesAndSessions(
    store: WorkflowHost['store'],
    ticketId: string,
    assignmentId: string,
    batch: BatchRecord,
    keepRound: number,
    reason: string,
  ): void {
    const siblingSessionIds: string[] = []
    for (const tc of batch.checkpoint.turns) {
      if (tc.round === keepRound) continue
      const sid = workflowSessionId(assignmentId, tc.step, tc.round)
      this.host.effects.cancel('launch', sid)
      siblingSessionIds.push(sid)
    }
    store.afterCommit(() => {
      for (const sid of siblingSessionIds) {
        const ctrl = this.turnControllers.get(sid)
        if (ctrl) {
          this.turnControllers.delete(sid)
          ctrl.abort(new Error(reason))
        }
      }
      this.trackStop(ticketId, this.cleanupSessions(siblingSessionIds, reason, false))
    })
  }

  private async deliverPending(ticketId: string, assignmentId: string, batchId: string): Promise<void> {
    await this.waitStopping(ticketId)
    const { store } = this.host
    let wokenKey: string | undefined
    try {
      for (;;) {
        if (this.host.closing()) return
        if (this.host.paused()) throw new Later('Processing is paused')
        const ticket = store.tickets.get(ticketId)
        const assignment = ticket && liveTicket(ticket) ? runningAssignment(ticket) : undefined
        const run = this.readRun(ticketId, assignmentId)
        const batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(assignmentId) : undefined
        const inputId = ticket?.undelivered[0]
        if (!ticket || !assignment || assignment.id !== assignmentId || !run || !batch || batch.id !== batchId || inputId === undefined) return
        if (batch.checkpoint.dropRound !== null) return
        if (run.deadline !== null && this.now() >= run.deadline) {
          await this.expireRun(ticketId, assignmentId)
          return
        }

        if (!this.checkAuthorization(ticketId, assignmentId)) return

        // Choose recipient: pinned `delivery.round` if same `inputId` already started, else first executing unsubmitted turn in declaration order.
        let targetTurn: TurnCheckpoint | undefined
        if (batch.checkpoint.delivery && batch.checkpoint.delivery.inputId === inputId) {
          targetTurn = batch.checkpoint.turns.find(t => t.round === batch.checkpoint.delivery!.round && t.phase === 'executing')
          if (!targetTurn) return
        } else {
          targetTurn = batch.checkpoint.turns.find(t => t.phase === 'executing')
        }
        if (!targetTurn) return
        const attempt = store.workflows.attempt(assignmentId, targetTurn.round)
        if (!attempt?.binding || attempt.output !== null) return
        const { binding } = attempt

        // Pin `delivery` recipient so a post-accept flush failure reconciles on the exact same session and never double-delivers to a sibling.
        if (!batch.checkpoint.delivery || batch.checkpoint.delivery.inputId !== inputId || batch.checkpoint.delivery.round !== targetTurn.round) {
          store.atomic(() => {
            const r = this.readRun(ticketId, assignmentId)
            const b = store.workflows.activeBatch(assignmentId)
            if (!r || !isLivePhase(r.phase) || !b || b.id !== batchId || b.checkpoint.dropRound !== null) return
            store.workflows.saveBatch({
              ...b,
              checkpoint: { ...b.checkpoint, delivery: { inputId, round: targetTurn!.round } },
            }, 'active')
          })
        }

        // Only reserve wake/person slot when this recipient session does not already hold an active slot.
        if (wokenKey !== binding.sessionId && !this.liveSlots.has(binding.sessionId)) {
          if (wokenKey) { this.host.slots.free(wokenKey); wokenKey = undefined }
          const person = ticket.undelivered.some(id => fromPerson(ticket.inputs.find(item => item.id === id)))
          this.host.slots.reserve(binding.sessionId, person ? 'person' : 'wake')
          wokenKey = binding.sessionId
        }

        const input = ticket.inputs.find(item => item.id === inputId)
        const signal = this.turnSignalFor(assignmentId, binding.sessionId)
        const node = run.plan.definition.nodes.get(targetTurn.step)!
        const managedWritable = batchUsesGit(run.plan, run.state.batch) && isWritableModelTurn(run.plan, targetTurn.step)
        const stepCwd = managedWritable && batch.checkpoint.git.kind === 'open'
          ? (await this.lanes.create({ assignmentId, firstRound: batch.firstRound, id: batch.id, origin: batch.checkpoint.git.origin }, { step: targetTurn.step, round: targetTurn.round }, signal))
          : (ticket.execution?.directory ?? '')

        if (!this.checkAuthorization(ticketId, assignmentId)) return
        let accepted = false
        try {
          if (!this.host.context.agents.get(binding.sessionId as SessionId)) {
            await this.host.sessions.ensure(
              binding.sessionId,
              stepCwd,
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
              const r = this.readRun(ticketId, assignmentId)
              const b = r ? store.workflows.activeBatch(assignmentId) : undefined
              const tc = b?.checkpoint.turns.find(t => t.round === targetTurn!.round)
              const att = r ? store.workflows.attempt(assignmentId, targetTurn!.round) : undefined
              if (!current || active?.id !== assignmentId || !r || !b || b.id !== batchId || b.checkpoint.dropRound !== null || tc?.phase !== 'executing' || att?.output !== null) {
                throw new Error('Workflow step is no longer accepting inputs')
              }
              this.host.authorize(ticketId)
              if (this.stopping.has(ticketId)) throw new Later('Workflow session cleanup is in progress')
            }
            authorize()
            const trigger = input.kind === 'trigger' ? await this.triggerCard(ticket, input.triggerId, input.note, signal) : undefined
            const message = inputMessage(input, trigger)
            if (message !== undefined) {
              const text = message.length > ASSIGNMENT_CHARS
                ? JSON.stringify(capped(message, ASSIGNMENT_CHARS, inputResource(ticket.id, input.id)))
                : message
              await this.host.sessions.prompt(
                binding.sessionId,
                input.id,
                text,
                'steer',
                authorize,
                () => {
                  accepted = true
                  this.liveSlots.set(binding.sessionId, binding)
                },
                signal,
              )
            }
          }
        } catch (error) {
          if (accepted) {
            // Accepted into session inbox before flush failure; keep `delivery` pinned for idempotent reconciliation on retry.
            if (this.host.closing()) throw error
            return
          }
          if (this.host.closing() || error instanceof Later) throw error
          if (signal.aborted) return
          if (this.handleAuthorizationFailure(ticketId, assignmentId, error)) return
          const current = store.tickets.get(ticketId)
          const r = this.readRun(ticketId, assignmentId)
          const b = r ? store.workflows.activeBatch(assignmentId) : undefined
          const tc = b?.checkpoint.turns.find(t => t.round === targetTurn!.round)
          const att = r ? store.workflows.attempt(assignmentId, targetTurn!.round) : undefined
          if (!current || !liveTicket(current) || runningAssignment(current)?.id !== assignmentId || !r || !b || b.id !== batchId || tc?.phase !== 'executing' || att?.output !== null) {
            return
          }
          this.host.engine.deliveryFailed(ticketId, assignmentId, String(error))
          throw error
        }

        store.atomic(() => {
          this.host.engine.inputsDelivered(ticketId, assignmentId, [inputId])
          const b = store.workflows.activeBatch(assignmentId)
          if (b && b.id === batchId && b.checkpoint.delivery?.inputId === inputId) {
            store.workflows.saveBatch({ ...b, checkpoint: { ...b.checkpoint, delivery: null } }, 'active')
          }
        })

        // If `user/message` arrived before `inputsDelivered` committed, record it as read from session history.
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
    } catch (error) {
      if (!this.handleAuthorizationFailure(ticketId, assignmentId, error)) throw error
    } finally {
      if (wokenKey) {
        this.host.slots.free(wokenKey)
        this.host.effects.kick()
      }
    }
  }

  private publicationRefusal(run: Run): string | null {
    if (run.error !== null) return run.error
    try { this.host.authorize(run.ticketId); return null }
    catch (error) {
      if (error instanceof WorkflowLibraryError) return error.message
      throw error
    }
  }

  /** Preserve an already published commit, but never advance the router after authorization was lost. */
  private closeUnauthorizedPublication(ticket: Ticket, run: Run, batch: BatchRecord, target: string): BatchRecord | undefined {
    const refusal = this.publicationRefusal(run)
    if (!refusal) return
    const { store } = this.host
    const reason = `${refusal}; commit ${target} was already published to ticket checkout.`
    const closed: BatchRecord = { ...batch, resolution: 'applied' }
    store.workflows.saveBatch(closed, 'active')
    store.workflows.save({ ...run, phase: 'blocked', error: reason }, run.revision)
    this.host.effects.cancel('workflow', run.assignmentId)
    this.cancelAssignmentLaunches(run.assignmentId)
    const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary: reason, question: null })
    this.host.sessions.relay(`wf:${run.assignmentId}:${batch.firstRound}:blocked-published`, resultRelay(updated, 'blocked', reason).text)
    store.afterCommit(() => { this.releaseRun(run.assignmentId, reason) })
    return closed
  }

  private async reconcilePublishingOnResume(ticket: Ticket, run: Run, batch: BatchRecord, expired: boolean): Promise<void> {
    const { store } = this.host
    const gitState = batch.checkpoint.git
    if (gitState.kind !== 'prepared' && gitState.kind !== 'publishing') return
    const laneBatch: LaneBatch = { assignmentId: run.assignmentId, firstRound: batch.firstRound, id: batch.id, origin: gitState.origin }
    const target = gitState.target
    const obs = await this.lanes.observe(laneBatch, target, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
      .catch(err => ({ kind: 'diverged' as const, detail: `Failed observing ticket during resume: ${String(err)}`, paths: [] }))

    if (obs.kind === 'target') {
      // Git commit `target` is already cleanly on the ticket checkout: ONLY commit SQLite, never re-publish!
      if (expired) {
        const reason = `Workflow "${run.plan.id}" expired while publishing; commit ${target} was already published to ticket checkout.`
        let closed: BatchRecord | undefined
        store.atomic(() => {
          const r = store.workflows.get(run.assignmentId)
          const b = store.workflows.activeBatch(run.assignmentId)
          if (!r || !isLivePhase(r.phase) || !b || b.id !== batch.id) return
          closed = { ...b, resolution: 'applied' }
          store.workflows.saveBatch(closed, 'active')
          store.workflows.save({ ...r, phase: 'expired', error: reason }, r.revision)
          const updated = this.host.engine.report(ticket.id, { state: 'blocked', summary: reason, question: null })
          this.host.sessions.relay(`wf:${run.assignmentId}:${b.firstRound}:expired-published`, resultRelay(updated, 'blocked', reason).text)
        })
        if (closed) await this.cleanupBatchRecord(closed, ticket.execution?.directory ?? '')
        return
      }
      const lastReport = this.reconstructLastReport(run, batch)
      if (!lastReport) {
        this.isolateCorrupt(ticket.id, run.assignmentId, new WorkflowCorruptError('Cannot reconstruct final report for published batch'))
        return
      }
      let closedForCleanup: BatchRecord | undefined
      store.atomic(() => {
        const t = store.tickets.get(ticket.id)
        const r = store.workflows.get(run.assignmentId)
        const b = store.workflows.activeBatch(run.assignmentId)
        if (!t || !r || !b || b.id !== batch.id) return
        if (!this.closeUnauthorizedPublication(t, r, b, target)) this.commitSettledBatchInTx(t, r, b, lastReport, target)
        closedForCleanup = store.workflows.batch(run.assignmentId, b.firstRound)
      })
      if (closedForCleanup && closedForCleanup.cleanupPending && closedForCleanup.resolution !== 'active') {
        await this.cleanupBatchRecord(closedForCleanup, ticket.execution?.directory ?? '')
      }
      return
    }

    // No commit was published. Do not replay ref CAS (including a staged target) after revocation.
    const refusal = this.publicationRefusal(run)
    if (refusal) {
      const resolution = obs.kind === 'base' ? 'discarded' : 'inspect'
      this.terminateRun(ticket.id, run.assignmentId, 'blocked', resolution, refusal)
      return
    }

    if (obs.kind === 'base') {
      if (expired) {
        await this.expireRun(ticket.id, run.assignmentId)
        return
      }
      // Continue publishing original `target` without re-integrating.
      this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: ticket.id, assignmentId: run.assignmentId })
      return
    }

    if (obs.kind === 'staged_target') {
      if (gitState.kind === 'publishing' && !expired) {
        // Re-enter `publish()` to finish the ref CAS using oldvalue B.
        this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: ticket.id, assignmentId: run.assignmentId })
        return
      }
      const detail = `Ticket workspace has staged target ${target} in ${gitState.kind} state${expired ? ' (expired)' : ''}; manual inspection required.`
      this.blockRunForInspect(ticket.id, run.assignmentId, detail)
      return
    }

    const detail = `Ticket workspace diverged during ${gitState.kind} (expected ${gitState.origin.base} or ${target}): ${obs.detail}${obs.paths.length ? ` [${obs.paths.map(p => JSON.stringify(p)).join(', ')}]` : ''}`
    this.blockRunForInspect(ticket.id, run.assignmentId, detail)
  }

  private async reconcileActiveBatchOnResume(ticket: Ticket, run: Run, batch: BatchRecord): Promise<void> {
    const { store } = this.host
    const { assignmentId } = run
    const managed = batch.checkpoint.git.kind !== 'none'
    const openOrigin = batch.checkpoint.git.kind === 'open' ? batch.checkpoint.git.origin : undefined
    const laneBatch: LaneBatch | undefined = openOrigin
      ? { assignmentId, firstRound: batch.firstRound, id: batch.id, origin: openOrigin }
      : undefined

    // 1. Check if any executing turn has NO output (possible in-flight model execution before crash -> never blind-retry!).
    const interruptedExecuting: TurnCheckpoint[] = []
    const executingWithOutput: TurnCheckpoint[] = []
    for (const tc of batch.checkpoint.turns) {
      if (tc.phase !== 'executing') continue
      const att = store.workflows.attempt(assignmentId, tc.round)
      if (att?.output) executingWithOutput.push(tc)
      else interruptedExecuting.push(tc)
    }

    if (interruptedExecuting.length > 0) {
      await this.cleanupSessions(store.workflows.sessions(assignmentId), 'dsh-superagent restarted', false)
      const auditedTurns = batch.checkpoint.turns
        .filter(t => t.audit?.kind === 'commit')
        .map(t => ({ step: t.step, round: t.round, audit: t.audit! }))
      let preservedInfo = ''
      let resolution: 'discarded' | 'inspect' = 'discarded'
      if (laneBatch && auditedTurns.length > 0 && this.lanes.preserveRecoveryRefs) {
        try {
          const preserved = await this.lanes.preserveRecoveryRefs(laneBatch, auditedTurns, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
          if (preserved.length > 0) {
            preservedInfo = ` (recovery refs: ${preserved.map(p => `${p.ref}=${p.oid.slice(0, 12)}`).join(', ')})`
          }
        } catch {
          // Could not copy to recovery namespace -> keep original batch intact in `inspect` so audited refs are never deleted!
          resolution = 'inspect'
          preservedInfo = ` (audited snapshots kept in inspect: ${auditedTurns.map(t => `${t.step}#${t.round}=${(t.audit as Extract<Audit, { kind: 'commit' }>).oid.slice(0, 12)}`).join(', ')})`
        }
      } else if (auditedTurns.length > 0) {
        resolution = 'inspect'
        preservedInfo = ` (audited snapshots kept in inspect: ${auditedTurns.map(t => `${t.step}#${t.round}=${(t.audit as Extract<Audit, { kind: 'commit' }>).oid.slice(0, 12)}`).join(', ')})`
      }
      const names = interruptedExecuting.map(t => `"${t.step}" (round ${t.round})`).join(', ')
      const reason = `Workflow step ${names} was interrupted during execution; inspect the workspace and external changes${preservedInfo}, then retry explicitly.`
      this.terminateRun(ticket.id, assignmentId, 'failed', resolution, reason)
      return
    }

    // 2. Stop any residual sessions for executing-with-output, submitted, or starting turns.
    const toStopSessions: string[] = []
    for (const tc of batch.checkpoint.turns) {
      if (tc.phase === 'submitted' || tc.phase === 'starting' || tc.phase === 'executing') {
        const att = store.workflows.attempt(assignmentId, tc.round)
        if (att?.binding) toStopSessions.push(att.binding.sessionId)
      }
    }
    if (toStopSessions.length > 0) {
      await this.cleanupSessions(toStopSessions, 'Workflow resumed after restart', false)
    }

    // 3. Reconcile `starting` turns (guaranteed not sent): clean up half-built lanes and reset to `queued`.
    const startingTurns = batch.checkpoint.turns.filter(t => t.phase === 'starting')
    if (startingTurns.length > 0) {
      // If `needs_base` was interrupted during prepare, verify existing workspace before re-enqueuing.
      if (batch.checkpoint.git.kind === 'needs_base') {
        const workspace = ticket.execution?.directory ?? ''
        const exists = workspace ? await stat(workspace).then(() => true, () => false) : false
        if (exists) {
          try {
            await this.lanes.baseline(workspace, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
          } catch (error) {
            this.blockRunForInspect(
              ticket.id,
              assignmentId,
              `Workspace prepare may have been interrupted before baseline was recorded (${error instanceof Error ? error.message : String(error)}); inspect before retrying.`,
            )
            return
          }
        }
      } else if (laneBatch) {
        for (const tc of startingTurns) {
          if (isWritableModelTurn(run.plan, tc.step)) {
            await this.lanes.removeTurn(laneBatch, { step: tc.step, round: tc.round }, AbortSignal.timeout(CLEANUP_TIMEOUT_MS)).catch(() => {})
          }
        }
      }
    }

    // 4. Verify already-audited `ready` / `review` commits still match their pinned refs & step constraints.
    if (managed && laneBatch) {
      for (const tc of batch.checkpoint.turns) {
        if ((tc.phase === 'ready' || tc.phase === 'review') && tc.audit?.kind === 'commit') {
          const node = run.plan.definition.nodes.get(tc.step)!
          try {
            await verifyTurnRefAudit(
              this.laneHost,
              laneBatch,
              { step: tc.step, round: tc.round },
              tc.audit.oid,
              tc.audit.paths,
              node.step.options?.allowed_paths,
              AbortSignal.timeout(CLEANUP_TIMEOUT_MS),
            )
          } catch (error) {
            this.blockRunForInspect(
              ticket.id,
              assignmentId,
              `Persisted audited commit for step "${tc.step}" (round ${tc.round}) failed verification on resume: ${error instanceof Error ? error.message : String(error)}`,
            )
            return
          }
          // Already audited & pinned -> remove any leftover turn worktree on disk.
          await this.lanes.removeTurn(laneBatch, { step: tc.step, round: tc.round }, AbortSignal.timeout(CLEANUP_TIMEOUT_MS)).catch(() => {})
        }
      }
    }

    // 5. Persist normalized turn phases (`starting -> queued`, `executing+output -> submitted`) in one tx.
    if (startingTurns.length > 0 || executingWithOutput.length > 0) {
      store.atomic(() => {
        const r = store.workflows.get(assignmentId)
        const b = store.workflows.activeBatch(assignmentId)
        if (!r || !isLivePhase(r.phase) || !b || b.id !== batch.id) return
        const nextTurns = b.checkpoint.turns.map(tc => {
          if (tc.phase === 'starting') return { ...tc, phase: 'queued' as const }
          if (tc.phase === 'executing' && executingWithOutput.some(e => e.round === tc.round)) {
            return { ...tc, phase: 'submitted' as const }
          }
          return tc
        })
        store.workflows.saveBatch({ ...b, checkpoint: { ...b.checkpoint, turns: nextTurns } }, 'active')
        store.workflows.save({ ...r, phase: aggregateRunPhase(nextTurns, b.checkpoint.dropRound) }, r.revision)
      })
    }

    // 6. Enqueue `workflow` effect if any turn needs launching, settling, batch integration, or human waiting check.
    const latestBatch = store.workflows.activeBatch(assignmentId)
    if (!latestBatch) return
    const needsDrive = latestBatch.checkpoint.turns.some(tc => tc.phase === 'queued' || tc.phase === 'submitted')
      || latestBatch.checkpoint.turns.every(tc => tc.phase === 'ready')
    if (needsDrive) {
      this.host.effects.enqueue('workflow', assignmentId, { ticketId: ticket.id, assignmentId })
    }
  }

  private isLaunchEffectStillValid(effectKey: string, payload: unknown): boolean {
    const { store } = this.host
    if (!payload || typeof payload !== 'object') return false
    const p = payload as Partial<StepLaunch>
    if (typeof p.ticketId !== 'string' || typeof p.assignmentId !== 'string' || typeof p.batchId !== 'string' || !p.turn) return false
    if (workflowSessionId(p.assignmentId, p.turn.step, p.turn.round) !== effectKey) return false
    const ticket = store.tickets.get(p.ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== p.assignmentId || latest.state === 'ended') return false
    let run: Run | undefined
    let batch: BatchRecord | undefined
    try {
      run = store.workflows.get(p.assignmentId)
      batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(p.assignmentId) : undefined
    } catch { return false }
    if (!run || !isLivePhase(run.phase) || !batch || batch.id !== p.batchId || batch.checkpoint.dropRound !== null) return false
    const tc = batch.checkpoint.turns.find(t => t.step === p.turn!.step && t.round === p.turn!.round)
    return tc?.phase === 'queued'
  }

  private async expireRun(ticketId: string, assignmentId: string): Promise<void> {
    const { store } = this.host
    let sessionIds: string[] = []
    let closedBatch: BatchRecord | undefined
    let ticketDir = ''
    let wasPublishing = false
    const expired = store.atomic(() => {
      const ticket = store.tickets.get(ticketId)
      const latest = ticket && latestAssignment(ticket)
      const run = store.workflows.get(assignmentId)
      if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || !run || !isLivePhase(run.phase)) return false
      if (run.deadline === null || this.now() < run.deadline) return false
      const activeBatch = store.workflows.activeBatch(assignmentId)
      wasPublishing = activeBatch?.checkpoint.git.kind === 'publishing'
      if (wasPublishing) {
        // Let the active bounded publisher finish and reconcile via `runBatchPublication`.
        return false
      }
      const aborted = advance(run.plan.definition, run.state, { kind: 'abort' })
      const nextState: State = aborted.ok
        ? aborted.state
        : { ...run.state, status: { kind: 'aborted' }, batch: [], received: [] }
      const mins = run.plan.definition.definition.limits.max_minutes
      const reason = `Workflow "${run.plan.id}" exceeded max_minutes limit (${mins ?? '?'} min).`
      if (activeBatch) {
        closedBatch = { ...activeBatch, resolution: 'discarded' }
        store.workflows.saveBatch(closedBatch, 'active')
      }
      store.workflows.save({ ...run, phase: 'expired', state: nextState, error: reason }, run.revision)
      this.host.effects.cancel('workflow', assignmentId)
      this.cancelAssignmentLaunches(assignmentId)
      const updated = this.host.engine.report(ticketId, { state: 'blocked', summary: reason, question: null })
      this.host.sessions.relay(`wf:${assignmentId}:expired`, resultRelay(updated, 'blocked', reason).text)
      sessionIds = store.workflows.sessions(assignmentId)
      ticketDir = ticket.execution?.directory ?? ''
      store.afterCommit(() => { this.releaseRun(assignmentId, reason) })
      return true
    })
    if (expired) {
      this.trackStop(ticketId, this.cleanupAfterStop(ticketId, assignmentId, sessionIds, 'Workflow max_minutes expired', closedBatch, ticketDir, false))
    }
  }

  private blockRun(ticketId: string, assignmentId: string, reason: string, sourceRound?: number): void {
    this.terminateRun(ticketId, assignmentId, 'blocked', 'discarded', reason, sourceRound)
  }

  private blockRunForInspect(ticketId: string, assignmentId: string, reason: string, sourceRound?: number): void {
    this.terminateRun(ticketId, assignmentId, 'blocked', 'inspect', reason, sourceRound)
  }

  private failRun(ticketId: string, assignmentId: string, reason: string, sourceRound?: number): void {
    this.terminateRun(ticketId, assignmentId, 'failed', 'discarded', reason, sourceRound)
  }

  /** Atomically transition a live run to `blocked` or `failed`, close its active batch, cancel sibling work, and clean up `afterCommit`. */
  private terminateRun(
    ticketId: string,
    assignmentId: string,
    phase: 'blocked' | 'failed',
    batchResolution: 'discarded' | 'inspect',
    reason: string,
    sourceRound?: number,
  ): void {
    const { store } = this.host
    try {
      store.atomic(() => {
        const ticket = store.tickets.get(ticketId)
        const latest = ticket && latestAssignment(ticket)
        const run = store.workflows.get(assignmentId)
        if (!ticket || !liveTicket(ticket) || latest?.id !== assignmentId || latest.state === 'ended'
          || !run || run.ticketId !== ticketId || !isLivePhase(run.phase)) return
        const activeBatch = store.workflows.activeBatch(assignmentId)
        // A cancelling/failing sibling must never overwrite an already-frozen dropped batch.
        if (activeBatch && activeBatch.checkpoint.dropRound !== null && sourceRound !== activeBatch.checkpoint.dropRound) {
          return
        }
        let finalReason = reason
        if (activeBatch && batchResolution === 'discarded' && !reason.includes('refs/dsh-superagent/recovery/')) {
          const audited = activeBatch.checkpoint.turns.filter(t => t.audit?.kind === 'commit')
          if (audited.length > 0) {
            const refsNote = audited
              .map(t => `refs/dsh-superagent/recovery/${activeBatch.id}/turn-${t.round}=${(t.audit as Extract<Audit, { kind: 'commit' }>).oid.slice(0, 12)}`)
              .join(', ')
            finalReason = `${reason} (recovery refs: ${refsNote})`
          }
        }
        const closedBatch = activeBatch ? { ...activeBatch, resolution: batchResolution } : undefined
        if (closedBatch) {
          store.workflows.saveBatch(closedBatch, 'active')
        }
        store.workflows.save({ ...run, phase, error: finalReason }, run.revision)
        this.host.effects.cancel('workflow', assignmentId)
        this.cancelAssignmentLaunches(assignmentId)
        const updated = this.host.engine.report(ticketId, { state: phase, summary: finalReason, question: null })
        const firstRound = activeBatch?.firstRound ?? run.state.batch[0]?.round ?? run.revision
        this.host.sessions.relay(`wf:${assignmentId}:${firstRound}:${phase}`, resultRelay(updated, phase, finalReason).text)
        const sessionIds = store.workflows.sessions(assignmentId)
        const ticketDir = ticket.execution?.directory ?? ''
        store.afterCommit(() => {
          this.releaseRun(assignmentId, finalReason)
          this.trackStop(
            ticketId,
            this.cleanupAfterStop(
              ticketId,
              assignmentId,
              sessionIds,
              finalReason,
              batchResolution === 'discarded' ? closedBatch : undefined,
              ticketDir,
              false,
            ),
          )
        })
      })
    } catch (error) {
      if (error instanceof WorkflowConflictError) return
      throw error
    }
  }

  private isolateCorrupt(ticketId: string, assignmentId: string, error: WorkflowCorruptError): void {
    const summary = `Workflow state corrupted (${assignmentId}): ${error.message}`
    this.options.health?.set({ state: 'error', detail: `ticket=${ticketId} assignment=${assignmentId}: ${error.name}`, at: new Date(this.now()).toISOString() })
    this.host.store.atomic(() => {
      const owner = this.host.store.workflows.ticketIdOfAssignment(assignmentId)
      if (owner !== undefined && owner !== ticketId) return
      this.host.store.workflows.markCorrupt(assignmentId, error.message)
      this.host.effects.cancel('workflow', assignmentId)
      this.cancelAssignmentLaunches(assignmentId)
      const ticket = this.host.store.tickets.get(ticketId)
      const latest = ticket && latestAssignment(ticket)
      if (ticket && liveTicket(ticket) && latest?.id === assignmentId && latest.state !== 'ended') {
        const updated = this.host.engine.report(ticketId, { state: 'failed', summary, question: null })
        this.host.sessions.relay(`wf:${assignmentId}:corrupt`, resultRelay(updated, 'failed', summary).text)
      }
      const sessionIds = this.host.store.workflows.sessions(assignmentId)
      this.host.store.afterCommit(() => {
        this.releaseRun(assignmentId, summary)
        this.trackStop(ticketId, this.cleanupSessions(sessionIds, summary, false))
      })
    })
  }

  private async onStepIdle(binding: StepBinding, agent: Agent): Promise<void> {
    await agent.whenIdle()
    if (agent.status !== 'idle' || this.host.closing() || this.reconciling) return
    const { store } = this.host
    const ticket = store.tickets.get(binding.ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== binding.assignmentId) {
      if (this.liveSlots.delete(binding.sessionId)) this.host.effects.kick()
      return
    }
    let run: Run | undefined
    let batch: BatchRecord | undefined
    try {
      run = store.workflows.get(binding.assignmentId)
      batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(binding.assignmentId) : undefined
    } catch { return }
    if (!run || !batch) {
      if (this.liveSlots.delete(binding.sessionId)) this.host.effects.kick()
      return
    }
    const tc = batch.checkpoint.turns.find(t => t.step === binding.step && t.round === binding.round)
    if (!tc) {
      if (this.liveSlots.delete(binding.sessionId)) this.host.effects.kick()
      return
    }

    if (tc.phase === 'submitted') {
      // Submitted turn went idle: `settleSubmittedTurn` handles stopping background work & releasing its slot!
      this.host.effects.enqueue('workflow', run.assignmentId, { ticketId: run.ticketId, assignmentId: run.assignmentId })
      return
    }
    if (tc.phase !== 'executing' || batch.checkpoint.dropRound !== null) {
      if (this.liveSlots.delete(binding.sessionId)) this.host.effects.kick()
      return
    }

    const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!attempt || attempt.output !== null) return

    // Confirm the initial step message was actually taken into session history before failing an unreported idle turn.
    const requestId = `wf:${binding.assignmentId}:${binding.round}`
    const promptMsgId = this.host.sessions.promptedId(requestId)
    const consumed = (this.consumedPrompts.get(binding.assignmentId)?.has(`${binding.sessionId}:${promptMsgId}`) ?? false)
      || agent.session.snapshotEvents().some(event => event.type === 'user/message' && event.data.id === promptMsgId)
    if (!consumed) return

    const refreshedBatch = store.workflows.activeBatch(binding.assignmentId)
    const refreshedTurn = refreshedBatch?.checkpoint.turns.find(t => t.step === binding.step && t.round === binding.round)
    const refreshedAttempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!refreshedBatch || refreshedBatch.id !== batch.id || refreshedBatch.checkpoint.dropRound !== null || refreshedTurn?.phase !== 'executing' || refreshedAttempt?.output !== null) {
      return
    }
    if (this.liveSlots.delete(binding.sessionId)) this.host.effects.kick()
    this.failRun(
      binding.ticketId,
      binding.assignmentId,
      `Step "${binding.step}" (round ${binding.round}) ended its turn without calling report_step; natural language output cannot substitute for a step report.`,
      binding.round,
    )
  }

  private onStepError(binding: StepBinding, error: unknown): void {
    if (this.host.closing() || this.reconciling) return
    const { store } = this.host
    const ticket = store.tickets.get(binding.ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== binding.assignmentId) return
    let run: Run | undefined
    let batch: BatchRecord | undefined
    try {
      run = store.workflows.get(binding.assignmentId)
      batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(binding.assignmentId) : undefined
    } catch { return }
    if (!run || !batch || batch.checkpoint.dropRound !== null) return
    const tc = batch.checkpoint.turns.find(t => t.step === binding.step && t.round === binding.round)
    if (!tc || tc.phase !== 'executing') return
    const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!attempt || attempt.output !== null) return
    this.failRun(binding.ticketId, binding.assignmentId, `Step "${binding.step}" failed: ${String(error)}`, binding.round)
  }

  private onStepDisposed(binding: StepBinding): void {
    if (this.host.closing() || this.reconciling) return
    const { store } = this.host
    const ticket = store.tickets.get(binding.ticketId)
    const latest = ticket && latestAssignment(ticket)
    if (!ticket || !liveTicket(ticket) || latest?.id !== binding.assignmentId) return
    let run: Run | undefined
    let batch: BatchRecord | undefined
    try {
      run = store.workflows.get(binding.assignmentId)
      batch = run && isLivePhase(run.phase) ? store.workflows.activeBatch(binding.assignmentId) : undefined
    } catch { return }
    if (!run || !batch || batch.checkpoint.dropRound !== null) return
    const tc = batch.checkpoint.turns.find(t => t.step === binding.step && t.round === binding.round)
    if (!tc || tc.phase !== 'executing') return
    const attempt = store.workflows.attempt(binding.assignmentId, binding.round)
    if (!attempt || attempt.output !== null) return
    this.failRun(binding.ticketId, binding.assignmentId, `Step "${binding.step}" (round ${binding.round}) session was disposed before calling report_step.`, binding.round)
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

    // Attach ONLY the most recent send-back reason whose back route actually targeted `stepId` (never leak a sibling arm's comment).
    const allAttempts = store.workflows.attempts(run.assignmentId)
    let sendBack: Record<string, unknown> | undefined
    for (let i = allAttempts.length - 1; i >= 0; i--) {
      const prev = allAttempts[i]!
      if (prev.round >= round || !prev.routed) continue
      const prevNode = run.plan.definition.nodes.get(prev.step)
      if (prev.review === 'sent_back' && prev.decision?.action === 'send_back') {
        const route = prevNode?.routes.get(prev.decision.outcome)
        if (route?.kind === 'back' && route.target === stepId) {
          sendBack = {
            from_step: prev.step,
            round: prev.round,
            outcome: prev.decision.outcome,
            comment: prev.decision.comment,
            ...(prev.output?.note ? { previous_note: prev.output.note } : {}),
          }
          break
        }
      }
      const prevLabel = prev.output?.outcome
      const prevRoute = prevNode?.routes.get(prevLabel)
      if (prevRoute?.kind === 'back' && prevRoute.target === stepId) {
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

  private formatTerminalSummary(attempts: readonly Attempt[], status: State['status'], run: Run): string {
    if (status.kind === 'done' || status.kind === 'dropped') {
      if (attempts.length === 1) {
        const only = attempts[0]!
        const body = only.output?.document ?? only.output?.note
          ?? (only.decision?.action === 'input' ? only.decision.value : '')
        return body || `Workflow "${run.plan.id}" finished (${status.kind}).`
      }
      const parts = attempts
        .map(att => {
          const body = att.output?.document ?? att.output?.note
            ?? (att.decision?.action === 'input' ? att.decision.value : '')
          return body ? `[${att.step}#${att.round}]\n${body}` : ''
        })
        .filter(Boolean)
      return parts.length ? parts.join('\n\n') : `Workflow "${run.plan.id}" finished (${status.kind}).`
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

  private turnSignalFor(assignmentId: string, sessionId: string): AbortSignal {
    const base = this.signalFor(assignmentId)
    let ctrl = this.turnControllers.get(sessionId)
    if (!ctrl || ctrl.signal.aborted) {
      ctrl = new AbortController()
      this.turnControllers.set(sessionId, ctrl)
    }
    return AbortSignal.any([base, ctrl.signal])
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

  /** Release all in-memory tracking (timer, assignment/turn AbortControllers, consumed prompts) for an assignment. */
  private releaseRun(assignmentId: string, abortReason?: string): void {
    this.clearDeadline(assignmentId)
    const controller = this.controllers.get(assignmentId)
    if (controller) {
      this.controllers.delete(assignmentId)
      if (abortReason !== undefined) controller.abort(new Error(abortReason))
    }
    for (const sid of this.host.store.workflows.sessions(assignmentId)) {
      const turnCtrl = this.turnControllers.get(sid)
      if (turnCtrl) {
        this.turnControllers.delete(sid)
        if (abortReason !== undefined) turnCtrl.abort(new Error(abortReason))
      }
    }
    this.consumedPrompts.delete(assignmentId)
  }

  private cancelAssignmentLaunches(assignmentId: string): void {
    const rows = this.host.store.db
      .prepare("SELECT key FROM effect WHERE kind = 'launch' AND json_extract(value, '$.assignmentId') = ?")
      .all(assignmentId)
    for (const row of rows) {
      this.host.effects.cancel('launch', String(row.key))
    }
  }

  private safeSessionBinding(sessionId: string): StepBinding | undefined {
    try { return this.host.store.workflows.session(sessionId) }
    catch { return undefined }
  }

  private async cleanupAfterStop(
    ticketId: string,
    assignmentId: string,
    sessionIds: readonly string[],
    reason: string,
    closedBatch: BatchRecord | undefined,
    ticketDir: string,
    waitPublisher: boolean,
  ): Promise<void> {
    await this.cleanupSessions(sessionIds, reason, false)
    // Always await any in-flight publisher AND active lane writers (launch/create, seal, integrate) before deleting lanes.
    let writersSettled = true
    const pub = this.publishers.get(assignmentId) ?? this.ticketPublishers.get(ticketId)
    if (pub) {
      const pubTimeout = waitPublisher ? PUBLISH_TIMEOUT_MS + 5_000 : SHUTDOWN_STOP_MS
      const settledPub = await until(pub.catch(() => {}), undefined, pubTimeout)
      if (settledPub === false) writersSettled = false
    }
    const writers = this.assignmentWriters.get(assignmentId)
    if (writers && writers.size > 0) {
      const settledWriters = await until(Promise.allSettled([...writers]), undefined, SHUTDOWN_STOP_MS)
      if (settledWriters === false) writersSettled = false
    }
    if (!writersSettled) {
      if (closedBatch) {
        this.reportCleanupHealth(closedBatch.id, `Deferred cleanup for batch ${closedBatch.id}: active lane writers did not settle within timeout`)
      }
      return
    }
    if (closedBatch && closedBatch.cleanupPending) {
      await this.cleanupBatchRecord(closedBatch, ticketDir)
    }
  }

  private async cleanupBatchRecord(record: BatchRecord, ticketDir: string): Promise<void> {
    if (!record.cleanupPending || record.resolution === 'active' || record.resolution === 'inspect') return
    try {
      // Preserve valid audited commits under `refs/dsh-superagent/recovery/` before deleting temp workflow refs on failed/blocked runs.
      if (
        record.resolution === 'discarded'
        && (record.checkpoint.git.kind === 'open' || record.checkpoint.git.kind === 'prepared' || record.checkpoint.git.kind === 'publishing')
        && this.lanes.preserveRecoveryRefs
      ) {
        const phase = this.safeRunPhase(record.assignmentId)
        if (phase === 'failed' || phase === 'blocked') {
          const audited = record.checkpoint.turns
            .filter(t => t.audit?.kind === 'commit')
            .map(t => ({ step: t.step, round: t.round, audit: t.audit! }))
          if (audited.length > 0) {
            const laneBatch: LaneBatch = {
              assignmentId: record.assignmentId,
              firstRound: record.firstRound,
              id: record.id,
              origin: record.checkpoint.git.origin,
            }
            await this.lanes.preserveRecoveryRefs(laneBatch, audited, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
          }
        }
      }
      await this.lanes.cleanup(record, ticketDir, AbortSignal.timeout(CLEANUP_TIMEOUT_MS))
      if (!this.host.closing()) {
        this.host.store.workflows.cleaned({
          assignmentId: record.assignmentId,
          firstRound: record.firstRound,
          id: record.id,
        })
      }
    } catch (error) {
      this.reportCleanupHealth(record.id, `Cleanup failed for batch ${record.id}: ${error instanceof Error ? error.message : String(error)}`)
    }
  }

  private safeRunPhase(assignmentId: string): RunPhase | undefined {
    try {
      const row = this.host.store.db.prepare('SELECT phase FROM workflow_runs WHERE assignment_id = ?').get(assignmentId)
      return row ? String(row.phase) as RunPhase : undefined
    } catch {
      return undefined
    }
  }

  private reportCleanupHealth(batchId: string, detail: string): void {
    this.options.health?.set({ state: 'error', detail: `batch=${batchId}: ${detail}`, at: new Date(this.now()).toISOString() })
  }

  private async cleanupSessions(sessionIds: readonly string[], reason: string, keepInbox: boolean): Promise<void> {
    let freed = false
    const results = await Promise.allSettled(sessionIds.map(async id => {
      const agent = this.host.context.agents.get(id as SessionId)
      if (agent) agent.cancel({ kind: 'user' }, { keepInbox })
      let bgErr: unknown
      await until(
        stopBackground(this.host.context, id, reason, keepInbox).catch((err: unknown) => { bgErr = err }),
        undefined,
        SHUTDOWN_STOP_MS,
      )
      if (agent) {
        const wentIdle = await until(agent.whenIdle(), undefined, SHUTDOWN_STOP_MS)
        if (wentIdle === false) {
          this.options.health?.set({
            state: 'error',
            detail: `Workflow session ${id} did not become idle within ${SHUTDOWN_STOP_MS}ms during cleanup`,
            at: new Date(this.now()).toISOString(),
          })
          return
        }
      }
      if (bgErr !== undefined) {
        this.options.health?.set({
          state: 'error',
          detail: `Workflow session ${id} background stop error: ${String(bgErr)}`,
          at: new Date(this.now()).toISOString(),
        })
        return
      }
      if (this.liveSlots.delete(id)) freed = true
    }))
    void results
    if (freed) this.host.effects.kick()
  }

  private trackWriter<T>(assignmentId: string, fn: () => Promise<T>): Promise<T> {
    let set = this.assignmentWriters.get(assignmentId)
    if (!set) {
      set = new Set()
      this.assignmentWriters.set(assignmentId, set)
    }
    const work = fn()
    const tracked: Promise<void> = work.then(() => {}, () => {}).finally(() => {
      const current = this.assignmentWriters.get(assignmentId)
      if (!current) return
      current.delete(tracked)
      if (current.size === 0) this.assignmentWriters.delete(assignmentId)
    })
    set.add(tracked)
    return work
  }

  private hasActiveStoppingOrPublisher(ticketId: string): boolean {
    return this.stopping.has(ticketId) || this.ticketPublishers.has(ticketId)
  }

  private wakeDeferredLaunches(ticketId: string): void {
    if (this.host.closing()) return
    try {
      this.host.store.db
        .prepare("UPDATE effect SET due = 0 WHERE kind = 'launch' AND json_extract(value, '$.ticketId') = ?")
        .run(ticketId)
    } catch { /* ignore if closing */ }
    this.host.effects.kick()
  }

  private trackStop(ticketId: string, work: Promise<void>): void {
    const entry: Promise<void> = Promise.all([this.stopping.get(ticketId), work.catch(() => {})])
      .then(() => {})
      .finally(() => {
        if (this.stopping.get(ticketId) === entry) this.stopping.delete(ticketId)
        this.wakeDeferredLaunches(ticketId)
      })
    this.stopping.set(ticketId, entry)
    void this.trackTask(entry)
  }

  private async waitStopping(ticketId: string): Promise<void> {
    const pub = this.ticketPublishers.get(ticketId)
    if (pub) await until(pub.catch(() => {}), this.host.lifetime)
    const pending = this.stopping.get(ticketId)
    if (pending) await until(pending, this.host.lifetime)
  }

  private trackTask(work: Promise<void>): Promise<void> {
    const tracked = work.catch(() => {}).finally(() => { this.tasks.delete(tracked) })
    this.tasks.add(tracked)
    return tracked
  }
}
