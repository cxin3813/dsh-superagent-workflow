/** Workflow runtime contracts, catalog loading, capability validation, batch checkpoints, and router state codecs. */
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { z } from 'zod'
import type { Context } from '@deepseek-ai/cordis'
import { key, type Assignment, type EngineForExecutor, type Executor, type Ticket } from '../../core/index.ts'
import { RoleModelSchema } from '../../policy.ts'
import type { Graph } from '../../workflow/model.ts'
import type { Report as RouterReport, State } from '../../workflow/router.ts'
import { WorkflowSchema, parseWorkflowYaml, type Step } from '../../workflow/schema.ts'
import type { Effects } from '../../app/effects.ts'
import type { Sessions } from '../../app/sessions.ts'
import type { Store } from '../../app/store.ts'
import type { WorkerSlots } from '../dsh.ts'

const text = z.string().refine(v => v.trim().length > 0, '不可为空白')
const token = text.refine(v => v === v.trim(), '不允许首尾空格')
const n = z.int().positive()

export const IdentitySchema = z.strictObject({ agent: z.literal('dsh'), route: RoleModelSchema })
export const CandidateSchema = IdentitySchema.extend({ hints: z.array(token) })
export const WorkflowId = token
export const WorkflowExecution = {
  cap: z.enum(['read-only', 'accept-edits']),
  candidates: z.array(CandidateSchema).min(1),
}
const base = { id: WorkflowId, source: token, ...WorkflowExecution }

export const Catalog = z.array(z.strictObject({ ...base, yaml: text }))
export const Snapshot = z.strictObject({ ...base, definition: WorkflowSchema })
export type Plan = z.output<typeof Snapshot>

/** Compile one catalog entry from its YAML 1.2 workflow string into a validated `Plan`. */
export function compile(item: z.infer<typeof Catalog>[number]): Plan {
  const { yaml, ...rest } = item
  return { ...rest, definition: parseWorkflowYaml(yaml) }
}

export const ReportArgs = z.strictObject({
  outcome: token.optional(),
  note: text.optional(),
  document: text.optional(),
})
export type StepReport = z.infer<typeof ReportArgs>

const target = { assignment_id: token, step: token, round: n, revision: z.int().nonnegative() }
export const Decision = z.discriminatedUnion('action', [
  z.strictObject({ ...target, action: z.literal('input'), value: z.string(), outcome: token.optional() }),
  z.strictObject({ ...target, action: z.literal('approve') }),
  z.strictObject({ ...target, action: z.literal('send_back'), outcome: token, comment: text }),
])
export type HumanDecision = z.infer<typeof Decision>

export const Phase = z.enum([
  'queued', 'executing', 'submitted', 'input', 'review',
  'done', 'dropped', 'limited', 'blocked', 'failed', 'aborted', 'expired',
])
export type RunPhase = z.infer<typeof Phase>

export const Binding = z.strictObject({
  ticketId: token,
  assignmentId: token,
  step: token,
  round: n,
  sessionId: token,
  identity: IdentitySchema,
  permission: z.enum(['read-only', 'accept-edits']),
})
export type StepBinding = z.infer<typeof Binding>

const Turn = z.strictObject({ step: token, round: n })
const Report = Turn.extend({ label: token.optional() })
const status = z.union([
  z.strictObject({ kind: z.enum(['running', 'done', 'dropped', 'aborted']) }),
  z.strictObject({ kind: z.literal('limited'), by: z.literal('max_rounds') }),
  z.strictObject({ kind: z.literal('limited'), by: z.literal('send_back'), step: token, label: token }),
  z.strictObject({ kind: z.literal('blocked'), by: z.literal('inactive_back'), step: token, target: token }),
])

export const WireState = z.strictObject({
  status,
  rounds: z.int().nonnegative(),
  batch: z.array(Turn).max(12),
  received: z.array(Report).max(11),
  completed: z.array(Report),
  backs: z.array(z.tuple([token, z.array(z.tuple([token, n]))])),
})
export type EncodedState = z.output<typeof WireState>

export const Oid = z.string().regex(/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/)
export const Baseline = z.strictObject({
  root: token,
  commonDir: token,
  gitDir: token,
  ref: z.string().startsWith('refs/heads/').nullable(),
  base: Oid,
})
export type Baseline = z.infer<typeof Baseline>

export const Audit = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('empty') }),
  z.strictObject({
    kind: z.literal('commit'),
    oid: Oid,
    paths: z.array(z.string().min(1)).min(1),
  }),
])
export type Audit = z.infer<typeof Audit>

export const TurnPhase = z.enum([
  'queued', 'starting', 'executing', 'submitted', 'input', 'review', 'ready',
])
export type TurnPhase = z.infer<typeof TurnPhase>

export const TurnCheckpoint = Turn.extend({
  phase: TurnPhase,
  audit: Audit.nullable(),
})
export type TurnCheckpoint = z.infer<typeof TurnCheckpoint>

export const Publication = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('none') }),
  z.strictObject({ kind: z.literal('needs_base') }),
  z.strictObject({ kind: z.literal('open'), origin: Baseline }),
  z.strictObject({
    kind: z.literal('prepared'),
    origin: Baseline,
    target: Oid,
  }),
  z.strictObject({
    kind: z.literal('publishing'),
    origin: Baseline,
    target: Oid,
  }),
])
export type Publication = z.infer<typeof Publication>

export const BatchCheckpoint = z.strictObject({
  version: z.literal(1),
  turns: z.array(TurnCheckpoint).min(1).max(12),
  git: Publication,
  dropRound: n.nullable(),
  delivery: z.strictObject({ inputId: token, round: n }).nullable(),
})
export type BatchCheckpoint = z.infer<typeof BatchCheckpoint>

export const Resolution = z.enum([
  'active', 'applied', 'discarded', 'inspect',
])
export type Resolution = z.infer<typeof Resolution>

export const BatchRecord = z.strictObject({
  assignmentId: token,
  firstRound: n,
  id: z.uuid(),
  checkpoint: BatchCheckpoint,
  resolution: Resolution,
  cleanupPending: z.boolean(),
})
export type BatchRecord = z.infer<typeof BatchRecord>
export type BatchKey = Pick<BatchRecord, 'assignmentId' | 'firstRound' | 'id'>

export const StepLaunch = z.strictObject({
  ticketId: token,
  assignmentId: token,
  batchId: z.uuid(),
  turn: Turn,
})
export type StepLaunch = z.infer<typeof StepLaunch>

export type LaunchPayload =
  | { ticketId: string; assignmentId: string; turn?: never; batchId?: never }
  | StepLaunch

/** Raised when a management HTTP workflow request is missing, malformed, or conflicts with current state. */
export class WorkflowError extends Error {
  constructor(readonly status: 400 | 404 | 409, message: string) { super(message) }
}

/** Raised when an optimistic concurrency check on `workflow_runs.revision` or `workflow_batches.resolution` fails inside a transaction. */
export class WorkflowConflictError extends Error {
  constructor(message = 'Workflow run revision conflict') { super(message) }
}

/** Raised when persisted workflow rows violate schema, graph, or cross-table invariants. */
export class WorkflowCorruptError extends Error {
  constructor(message: string, options?: { cause?: unknown }) { super(message, options) }
}

/** Live (non-terminal) workflow phases enforced by the SQLite partial unique index `workflow_live`. */
export const LIVE_PHASES: ReadonlySet<RunPhase> = new Set(['queued', 'executing', 'submitted', 'input', 'review'])

/** Returns whether `phase` represents an in-progress (non-terminal) workflow run. */
export const isLivePhase = (phase: RunPhase): boolean => LIVE_PHASES.has(phase)

/** Deterministic session ID for one workflow step round, avoiding the `worker-` prefix used by DshExecutor. */
export const workflowSessionId = (assignmentId: string, step: string, round: number): string =>
  `wf-${key(assignmentId, step, String(round))}`

/** Whether `sessionId` belongs to a workflow step session. */
export const isWorkflowSessionId = (sessionId: string): boolean => sessionId.startsWith('wf-')

/** Effective permission intersecting catalog `cap` with the step's optional permission. */
export function effectivePermission(cap: 'read-only' | 'accept-edits', step: Step): 'read-only' | 'accept-edits' {
  if (cap === 'read-only') return 'read-only'
  const perm = step.options?.permission
  if (perm === 'read-only' || perm === 'ask') return 'read-only'
  return 'accept-edits'
}

/** Whether `plan` enables Phase 3 managed Git lanes (parallel forward fan-out or editable `allowed_paths`). */
export function usesManagedGit(plan: Plan): boolean {
  for (const [, node] of plan.definition.nodes) {
    const { step } = node
    if (step.options?.allowed_paths?.length && effectivePermission(plan.cap, step) === 'accept-edits') return true
    for (const [, route] of node.routes) {
      if (route.kind === 'forward' && route.targets.length > 1) return true
    }
  }
  return false
}

/** Whether `stepId` in `plan` is a writable model step (`mode !== 'input'` and effective permission `'accept-edits'`). */
export function isWritableModelTurn(plan: Plan, stepId: string): boolean {
  const step = plan.definition.nodes.get(stepId)?.step
  return !!step && step.mode !== 'input' && effectivePermission(plan.cap, step) === 'accept-edits'
}

/** Whether a batch of turns requires managed Git lane isolation and publication. */
export function batchUsesGit(plan: Plan, batch: readonly { readonly step: string }[]): boolean {
  return usesManagedGit(plan) && batch.some(turn => isWritableModelTurn(plan, turn.step))
}

/** Project per-turn checkpoint phases into the outer `workflow_runs.phase` summary. */
export function aggregateRunPhase(turns: readonly TurnCheckpoint[], dropRound: number | null): RunPhase {
  if (dropRound !== null) return 'submitted'
  if (turns.some(t => t.phase === 'submitted')) return 'submitted'
  if (turns.every(t => t.phase === 'ready')) return 'submitted'
  if (turns.some(t => t.phase === 'executing')) return 'executing'
  if (turns.some(t => t.phase === 'queued' || t.phase === 'starting')) return 'queued'
  const human = turns.find(t => t.phase === 'input' || t.phase === 'review')
  return human ? human.phase as 'input' | 'review' : 'submitted'
}

/** Extract the effective router label for a step attempt, or `undefined` for single-`next` steps. */
export function effectiveAttemptOutcome(step: Step, attempt: Attempt | undefined): string | undefined {
  if ('next' in step) return undefined
  if (!attempt) return undefined
  if (step.mode === 'input') return attempt.decision?.action === 'input' ? attempt.decision.outcome : undefined
  if (step.mode === 'review') {
    if (attempt.review === 'sent_back' && attempt.decision?.action === 'send_back') return attempt.decision.outcome
    if (attempt.review === 'approved') return attempt.output?.outcome
    return undefined
  }
  return attempt.output?.outcome
}

export function capabilityIssue(definition: Graph): string | undefined {
  for (const [stepId, { step }] of definition.nodes) {
    if (step.mode === 'collab') return `steps.${stepId}.mode`
    if (step.input?.allow_attachments === true) return `steps.${stepId}.input.allow_attachments`
  }
}

/** Verify that a compiled workflow plan uses only supported executor capabilities. */
export function validatePlanCapabilities(plan: Plan, label = `workflow "${plan.id}"`): void {
  const path = capabilityIssue(plan.definition)
  if (path) throw new Error(`${label}: ${path} is not supported`)
}

/** Serialize a compiled `Plan` using its raw `Definition` (never stringifying the compiled `Graph`). */
export function serializePlan(plan: Plan): string {
  return JSON.stringify({
    id: plan.id,
    source: plan.source,
    cap: plan.cap,
    candidates: plan.candidates,
    definition: plan.definition.definition,
  })
}

/** Parse and capability-check a stored `Plan` snapshot JSON value. */
export function deserializePlan(raw: unknown): Plan {
  let plan: Plan
  try {
    plan = Snapshot.parse(raw)
  } catch (error) {
    throw new WorkflowCorruptError(`Invalid workflow plan snapshot: ${error instanceof Error ? error.message : String(error)}`, { cause: error })
  }
  try {
    validatePlanCapabilities(plan)
  } catch (error) {
    throw new WorkflowCorruptError(`Unsupported workflow plan snapshot: ${error instanceof Error ? error.message : String(error)}`, { cause: error })
  }
  return plan
}

/** Read the optional legacy catalog with original YAML and unique workflow/source ids. */
export function readWorkflowCatalog(stateDir: string): z.infer<typeof Catalog> | undefined {
  const path = join(stateDir, 'workflows.json')
  let rawText: string
  try {
    rawText = readFileSync(path, 'utf8')
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined
    throw new Error(`Failed to read ${path}: ${error instanceof Error ? error.message : String(error)}`, { cause: error })
  }
  let parsedJson: unknown
  try {
    parsedJson = JSON.parse(rawText)
  } catch (error) {
    throw new Error(`Invalid JSON in ${path}: ${error instanceof Error ? error.message : String(error)}`, { cause: error })
  }
  let entries: z.infer<typeof Catalog>
  try {
    entries = Catalog.parse(parsedJson)
  } catch (error) {
    if (error instanceof z.ZodError) {
      const detail = error.issues.map(issue => `${issue.path.join('.') || '<root>'}: ${issue.message}`).join('; ')
      throw new Error(`Invalid workflow catalog in ${path}: ${detail}`, { cause: error })
    }
    throw error
  }

  const seenSources = new Set<string>()
  const seenIds = new Set<string>()
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i]!
    const label = `${path}[${i}] (id="${entry.id}")`
    if (seenIds.has(entry.id)) {
      throw new Error(`${label}: duplicate workflow id "${entry.id}"`)
    }
    seenIds.add(entry.id)
    if (seenSources.has(entry.source)) {
      throw new Error(`${label}: duplicate source "${entry.source}" (at most one workflow per source)`)
    }
    seenSources.add(entry.source)
  }
  return entries
}

/** Load and validate `<stateDir>/workflows.json`; returns an empty map when the file does not exist. */
export function loadWorkflowCatalog(stateDir: string): ReadonlyMap<string, Plan> {
  const bySource = new Map<string, Plan>()
  for (const [i, entry] of (readWorkflowCatalog(stateDir) ?? []).entries()) {
    const label = `workflows.json[${i}] (id="${entry.id}")`
    let plan: Plan
    try {
      plan = compile(entry)
    } catch (error) {
      const detail = error instanceof z.ZodError
        ? error.issues.map(issue => `yaml.${issue.path.join('.') || '<root>'}: ${issue.message}`).join('; ')
        : error instanceof Error ? error.message : String(error)
      throw new Error(`${label}: ${detail}`, { cause: error })
    }
    validatePlanCapabilities(plan, label)
    bySource.set(plan.source, plan)
  }
  return bySource
}

/** Encode a router `State` into the wire representation validated by `WireState`. */
export function encode(s: State): EncodedState {
  return WireState.parse({
    ...s,
    received: s.received.map(item => item.label === undefined
      ? { step: item.step, round: item.round }
      : { step: item.step, round: item.round, label: item.label }),
    completed: [...s.completed.values()].map(item => item.label === undefined
      ? { step: item.step, round: item.round }
      : { step: item.step, round: item.round, label: item.label }),
    backs: [...s.backs].map(([id, counts]) => [id, [...counts]]),
  })
}

/** Decode and validate a wire router state, optionally checking step ids, declaration order, parallel limits, and labels against `graph`. */
export function decode(raw: unknown, graph?: Graph): State {
  let v: EncodedState
  try {
    v = WireState.parse(raw)
  } catch (error) {
    throw new WorkflowCorruptError(`Invalid workflow state: ${error instanceof Error ? error.message : String(error)}`, { cause: error })
  }

  const maxBatch = graph ? Math.min(12, graph.definition.limits.parallel) : 12
  if (v.status.kind === 'running') {
    if (v.batch.length < 1 || v.batch.length > maxBatch) {
      throw new WorkflowCorruptError(`Running workflow state must have 1..${maxBatch} active turns in batch (got ${v.batch.length})`)
    }
    if (v.received.length >= v.batch.length) {
      throw new WorkflowCorruptError(`Workflow received (${v.received.length}) must be a strict subset of batch (${v.batch.length})`)
    }
  } else {
    if (v.batch.length !== 0 || v.received.length !== 0) {
      throw new WorkflowCorruptError(`Terminal workflow state (${v.status.kind}) cannot have active batch or received turns`)
    }
  }

  const stepOrder = graph ? new Map([...graph.nodes.keys()].map((id, idx) => [id, idx])) : undefined
  const seenBatchSteps = new Set<string>()
  const seenRounds = new Set<number>()
  let lastOrder = -1
  for (let i = 0; i < v.batch.length; i++) {
    const turn = v.batch[i]!
    const expectedRound = v.rounds - v.batch.length + 1 + i
    if (turn.round > v.rounds || turn.round !== expectedRound) {
      throw new WorkflowCorruptError(
        `Active turn "${turn.step}" round ${turn.round} violates consecutive batch rounds ending at ${v.rounds} (expected ${expectedRound})`,
      )
    }
    if (seenBatchSteps.has(turn.step)) {
      throw new WorkflowCorruptError(`Duplicate active step "${turn.step}" in batch`)
    }
    seenBatchSteps.add(turn.step)
    if (seenRounds.has(turn.round)) {
      throw new WorkflowCorruptError(`Duplicate round ${turn.round} in workflow state`)
    }
    seenRounds.add(turn.round)
    if (graph) {
      const order = stepOrder!.get(turn.step)
      if (order === undefined) {
        throw new WorkflowCorruptError(`Unknown active step "${turn.step}"`)
      }
      if (order <= lastOrder) {
        throw new WorkflowCorruptError(`Active batch step "${turn.step}" is out of declaration order`)
      }
      lastOrder = order
    }
  }

  // Validate `received` is an ordered strict subset of `batch` matching both `step` and `round`.
  const batchIndexByKey = new Map<string, number>(v.batch.map((turn, idx) => [`${turn.step}#${turn.round}`, idx]))
  const received: RouterReport[] = []
  let lastBatchIdx = -1
  for (const report of v.received) {
    const idx = batchIndexByKey.get(`${report.step}#${report.round}`)
    if (idx === undefined) {
      throw new WorkflowCorruptError(`Received report "${report.step}"#${report.round} does not match an active batch turn`)
    }
    if (idx <= lastBatchIdx) {
      throw new WorkflowCorruptError(`Received report "${report.step}"#${report.round} is duplicated or out of batch order`)
    }
    lastBatchIdx = idx
    if (graph) {
      const node = graph.nodes.get(report.step)
      if (!node || !node.routes.has(report.label)) {
        throw new WorkflowCorruptError(`Invalid received label ${JSON.stringify(report.label)} for step "${report.step}"`)
      }
    }
    received.push(report.label === undefined
      ? { step: report.step, round: report.round }
      : { step: report.step, round: report.round, label: report.label })
  }

  const completed = new Map<string, RouterReport>()
  for (const report of v.completed) {
    if (completed.has(report.step)) {
      throw new WorkflowCorruptError(`Duplicate completed key "${report.step}"`)
    }
    if (seenBatchSteps.has(report.step)) {
      throw new WorkflowCorruptError(`Completed step "${report.step}" overlaps active batch`)
    }
    if (report.round > v.rounds) {
      throw new WorkflowCorruptError(`Completed round ${report.round} for step "${report.step}" exceeds state.rounds (${v.rounds})`)
    }
    if (seenRounds.has(report.round)) {
      throw new WorkflowCorruptError(`Duplicate round ${report.round} across completed/batch`)
    }
    seenRounds.add(report.round)
    if (graph) {
      const node = graph.nodes.get(report.step)
      if (!node) throw new WorkflowCorruptError(`Unknown completed step "${report.step}"`)
      const route = node.routes.get(report.label)
      if (!route) {
        throw new WorkflowCorruptError(`Invalid completed label ${JSON.stringify(report.label)} for step "${report.step}"`)
      }
      if (route.kind === 'back') {
        throw new WorkflowCorruptError(`Completed step "${report.step}" cannot hold back route label "${report.label}"`)
      }
    }
    completed.set(report.step, report.label === undefined
      ? { step: report.step, round: report.round }
      : { step: report.step, round: report.round, label: report.label })
  }

  const backs = new Map<string, Map<string, number>>()
  for (const [stepId, pairs] of v.backs) {
    if (backs.has(stepId)) {
      throw new WorkflowCorruptError(`Duplicate backs key "${stepId}"`)
    }
    const node = graph?.nodes.get(stepId)
    if (graph && !node) {
      throw new WorkflowCorruptError(`Unknown backs step "${stepId}"`)
    }
    const inner = new Map<string, number>()
    for (const [label, count] of pairs) {
      if (inner.has(label)) {
        throw new WorkflowCorruptError(`Duplicate backs label "${label}" for step "${stepId}"`)
      }
      if (node) {
        const route = node.routes.get(label)
        if (route?.kind !== 'back') {
          throw new WorkflowCorruptError(`Invalid backs label "${label}" for step "${stepId}"`)
        }
      }
      inner.set(label, count)
    }
    backs.set(stepId, inner)
  }

  if (graph) {
    if (v.status.kind === 'limited' && v.status.by === 'send_back') {
      const route = graph.nodes.get(v.status.step)?.routes.get(v.status.label)
      if (route?.kind !== 'back') {
        throw new WorkflowCorruptError(`Invalid limited send_back edge "${v.status.step}" -> "${v.status.label}"`)
      }
    } else if (v.status.kind === 'blocked' && v.status.by === 'inactive_back') {
      if (!graph.nodes.has(v.status.step) || !graph.nodes.has(v.status.target)) {
        throw new WorkflowCorruptError(`Unknown step in blocked inactive_back "${v.status.step}" -> "${v.status.target}"`)
      }
    }
  }

  return {
    status: v.status,
    rounds: v.rounds,
    batch: v.batch,
    received,
    completed,
    backs,
  }
}

/** Validate cross-table invariants between a live `Run`, its active `BatchRecord`, and its `Attempt` rows. */
export function validateActiveBatch(run: Run, record: BatchRecord, attempts: ReadonlyMap<number, Attempt>): void {
  const prefix = `workflow_batches(${run.assignmentId}#${record.firstRound}): `
  if (record.assignmentId !== run.assignmentId) {
    throw new WorkflowCorruptError(`${prefix}assignmentId mismatch`)
  }
  if (record.resolution !== 'active') {
    throw new WorkflowCorruptError(`${prefix}expected active resolution, got "${record.resolution}"`)
  }
  if (run.state.status.kind !== 'running' || run.state.batch.length === 0) {
    throw new WorkflowCorruptError(`${prefix}active batch cannot exist on non-running router state (${run.state.status.kind})`)
  }
  if (record.firstRound !== run.state.batch[0]!.round) {
    throw new WorkflowCorruptError(`${prefix}firstRound ${record.firstRound} does not match batch[0].round ${run.state.batch[0]!.round}`)
  }
  const { turns, git, dropRound, delivery } = record.checkpoint
  if (turns.length !== run.state.batch.length) {
    throw new WorkflowCorruptError(`${prefix}checkpoint turns length ${turns.length} does not match batch length ${run.state.batch.length}`)
  }
  const managed = batchUsesGit(run.plan, run.state.batch)
  if (!managed && git.kind !== 'none') {
    throw new WorkflowCorruptError(`${prefix}non-managed batch must have git.kind="none" (got "${git.kind}")`)
  }
  if (managed && git.kind === 'none') {
    throw new WorkflowCorruptError(`${prefix}managed Git batch cannot have git.kind="none"`)
  }

  const turnsByRound = new Map<number, TurnCheckpoint>()
  let commitCount = 0
  for (let i = 0; i < turns.length; i++) {
    const tc = turns[i]!
    const bt = run.state.batch[i]!
    if (tc.step !== bt.step || tc.round !== bt.round) {
      throw new WorkflowCorruptError(`${prefix}turn[${i}] (${tc.step}#${tc.round}) does not match batch[${i}] (${bt.step}#${bt.round})`)
    }
    turnsByRound.set(tc.round, tc)
    const node = run.plan.definition.nodes.get(tc.step)
    if (!node) throw new WorkflowCorruptError(`${prefix}unknown step "${tc.step}"`)
    const { step } = node
    const attempt = attempts.get(tc.round)
    const writable = managed && isWritableModelTurn(run.plan, tc.step)
    const expectedPerm = effectivePermission(run.plan.cap, step)

    if (attempt) {
      if (attempt.step !== tc.step || attempt.round !== tc.round || attempt.assignmentId !== run.assignmentId) {
        throw new WorkflowCorruptError(`${prefix}attempt key mismatch for round ${tc.round}`)
      }
      if (attempt.binding) {
        const b = attempt.binding
        if (b.ticketId !== run.ticketId || b.assignmentId !== run.assignmentId || b.step !== tc.step || b.round !== tc.round || b.permission !== expectedPerm) {
          throw new WorkflowCorruptError(`${prefix}attempt binding mismatch for ${tc.step}#${tc.round}`)
        }
      }
      if (attempt.decision) {
        const d = attempt.decision
        if (d.assignment_id !== run.assignmentId || d.step !== tc.step || d.round !== tc.round) {
          throw new WorkflowCorruptError(`${prefix}attempt decision target mismatch for ${tc.step}#${tc.round}`)
        }
        if (d.action === 'approve' && attempt.review !== 'approved') {
          throw new WorkflowCorruptError(`${prefix}approve decision requires review="approved" on ${tc.step}#${tc.round}`)
        }
        if (d.action === 'send_back' && attempt.review !== 'sent_back') {
          throw new WorkflowCorruptError(`${prefix}send_back decision requires review="sent_back" on ${tc.step}#${tc.round}`)
        }
      }
    }

    if (step.mode === 'input') {
      if (tc.phase !== 'input' && tc.phase !== 'ready') {
        throw new WorkflowCorruptError(`${prefix}input step ${tc.step}#${tc.round} has invalid phase "${tc.phase}"`)
      }
      if (tc.audit !== null) {
        throw new WorkflowCorruptError(`${prefix}input step ${tc.step}#${tc.round} cannot carry Git audit`)
      }
      if (attempt?.binding !== undefined && attempt.binding !== null) {
        throw new WorkflowCorruptError(`${prefix}input step ${tc.step}#${tc.round} cannot carry a session binding`)
      }
      if (tc.phase === 'ready' && attempt?.decision?.action !== 'input') {
        throw new WorkflowCorruptError(`${prefix}ready input step ${tc.step}#${tc.round} is missing input decision`)
      }
    } else {
      if (tc.phase === 'input') {
        throw new WorkflowCorruptError(`${prefix}model step ${tc.step}#${tc.round} cannot have phase "input"`)
      }
      if (tc.phase === 'executing' || tc.phase === 'submitted' || tc.phase === 'review') {
        if (!attempt?.binding) {
          throw new WorkflowCorruptError(`${prefix}step ${tc.step}#${tc.round} in phase "${tc.phase}" is missing session binding`)
        }
      }
      if (tc.phase === 'submitted' && !attempt?.output) {
        throw new WorkflowCorruptError(`${prefix}submitted step ${tc.step}#${tc.round} is missing output`)
      }
      if (tc.phase === 'review' && (!attempt?.output || attempt.review !== 'pending')) {
        throw new WorkflowCorruptError(`${prefix}review step ${tc.step}#${tc.round} must have output and review="pending"`)
      }
      if (tc.phase === 'ready') {
        if (!attempt?.output) {
          throw new WorkflowCorruptError(`${prefix}ready model step ${tc.step}#${tc.round} is missing output`)
        }
        if (step.mode === 'review' && attempt.review !== 'approved' && attempt.review !== 'sent_back') {
          throw new WorkflowCorruptError(`${prefix}ready review step ${tc.step}#${tc.round} must be approved or sent_back`)
        }
      }
      if (writable) {
        if (tc.phase === 'review' || tc.phase === 'ready') {
          if (tc.audit === null) {
            throw new WorkflowCorruptError(`${prefix}writable managed step ${tc.step}#${tc.round} in phase "${tc.phase}" is missing audit`)
          }
          if (tc.audit.kind === 'commit') commitCount++
        } else if (tc.audit !== null) {
          throw new WorkflowCorruptError(`${prefix}writable managed step ${tc.step}#${tc.round} in phase "${tc.phase}" cannot hold audit yet`)
        }
      } else if (tc.audit !== null) {
        throw new WorkflowCorruptError(`${prefix}non-writable step ${tc.step}#${tc.round} cannot carry Git audit`)
      }
    }
  }

  const receivedRounds = new Set<number>()
  for (const r of run.state.received) {
    receivedRounds.add(r.round)
    const tc = turnsByRound.get(r.round)
    const attempt = attempts.get(r.round)
    if (!tc || tc.phase !== 'ready' || !attempt || attempt.routed) {
      throw new WorkflowCorruptError(`${prefix}received turn ${r.step}#${r.round} must reference a ready unrouted attempt`)
    }
    const node = run.plan.definition.nodes.get(r.step)!
    const actual = effectiveAttemptOutcome(node.step, attempt)
    if (actual !== r.label) {
      throw new WorkflowCorruptError(
        `${prefix}received label ${JSON.stringify(r.label)} for ${r.step}#${r.round} does not match attempt outcome ${JSON.stringify(actual)}`,
      )
    }
  }

  // At most one `ready` turn may be absent from `state.received` (the final turn transitioning the batch, or `dropRound`).
  const readyOutsideReceived = turns.filter(tc => tc.phase === 'ready' && !receivedRounds.has(tc.round))
  if (
    readyOutsideReceived.length > 1
    || (readyOutsideReceived.length === 1 && !turns.every(tc => tc.phase === 'ready') && dropRound !== readyOutsideReceived[0]!.round)
  ) {
    throw new WorkflowCorruptError(
      `${prefix}invalid ready turns outside state.received: [${readyOutsideReceived.map(t => `${t.step}#${t.round}`).join(', ')}]`,
    )
  }

  if (dropRound !== null) {
    const tc = turnsByRound.get(dropRound)
    if (!tc) {
      throw new WorkflowCorruptError(`${prefix}dropRound ${dropRound} does not belong to this batch`)
    }
    const node = run.plan.definition.nodes.get(tc.step)!
    const attempt = attempts.get(dropRound)
    const label = effectiveAttemptOutcome(node.step, attempt)
    const route = node.routes.get(label)
    if (route?.kind !== 'end' || route.end !== 'dropped') {
      throw new WorkflowCorruptError(`${prefix}dropRound ${dropRound} (${tc.step}) does not resolve to a dropped route`)
    }
  }

  if (delivery !== null) {
    const deliveryTurn = turnsByRound.get(delivery.round)
    if (!deliveryTurn) {
      throw new WorkflowCorruptError(`${prefix}delivery round ${delivery.round} does not belong to this batch`)
    }
    const deliveryNode = run.plan.definition.nodes.get(deliveryTurn.step)
    if (!deliveryNode || deliveryNode.step.mode === 'input') {
      throw new WorkflowCorruptError(`${prefix}delivery round ${delivery.round} (${deliveryTurn.step}) must reference a model turn`)
    }
  }

  if (git.kind === 'needs_base') {
    let startingCount = 0
    for (const tc of turns) {
      if (tc.phase === 'starting') startingCount++
      const writable = isWritableModelTurn(run.plan, tc.step)
      if (!writable) continue
      const attempt = attempts.get(tc.round)
      if (
        tc.audit !== null
        || attempt?.binding != null
        || tc.phase === 'executing'
        || tc.phase === 'submitted'
        || tc.phase === 'review'
        || tc.phase === 'ready'
      ) {
        throw new WorkflowCorruptError(`${prefix}git.needs_base cannot coexist with writable turn ${tc.step}#${tc.round} in phase "${tc.phase}"`)
      }
    }
    if (startingCount > 1) {
      throw new WorkflowCorruptError(`${prefix}git.needs_base allows at most one starting turn (got ${startingCount})`)
    }
  }

  if (git.kind === 'prepared' || git.kind === 'publishing') {
    if (dropRound !== null) {
      throw new WorkflowCorruptError(`${prefix}git.${git.kind} cannot coexist with dropRound ${dropRound}`)
    }
    if (!turns.every(t => t.phase === 'ready')) {
      throw new WorkflowCorruptError(`${prefix}git.${git.kind} requires every turn in the batch to be ready`)
    }
    if (git.target === git.origin.base) {
      throw new WorkflowCorruptError(`${prefix}git.${git.kind} target cannot equal baseline commit`)
    }
    if (commitCount === 0) {
      throw new WorkflowCorruptError(`${prefix}git.${git.kind} requires at least one audited commit turn`)
    }
  }
}

export interface Run {
  ticketId: string
  assignmentId: string
  plan: Plan
  revision: number
  phase: RunPhase
  state: State
  startedAt: number
  deadline: number | null
  error: string | null
}

export interface Attempt {
  assignmentId: string
  step: string
  round: number
  binding: StepBinding | null
  output: StepReport | null
  decision: HumanDecision | null
  review: 'none' | 'pending' | 'approved' | 'sent_back'
  routed: boolean
  updatedAt: number
}

export interface BatchStore {
  activeBatch(assignmentId: string): BatchRecord | undefined
  batch(assignmentId: string, firstRound: number): BatchRecord | undefined
  insertBatch(row: BatchRecord): void
  saveBatch(row: BatchRecord, previous: Resolution): void
  pendingCleanup(): BatchKey[]
  cleaned(key: BatchKey): void
}

export interface WorkflowStore extends BatchStore {
  bind(ticketId: string, plan: Plan): void
  plan(ticketId: string): Plan | undefined
  get(assignmentId: string): Run | undefined
  insert(run: Run): void
  save(run: Run, expectedRevision: number): void
  attempt(assignmentId: string, round: number): Attempt | undefined
  put(attempt: Attempt): void
  session(id: string): StepBinding | undefined
  sessions(assignmentId: string): string[]
}

export type Receipt = { accepted: true } | { accepted: false; reason: string }

export interface WorkflowViewTurn {
  step: string
  round: number
  prompt: string
  choices: string[]
  required: boolean
  outcomes: string[]
  back: string[]
  output: StepReport | null
  session_id: string | null
}

export interface WorkflowView {
  lastOutput: StepReport | null
  assignment_id: string
  workflow_id: string
  phase: RunPhase
  revision: number
  current: WorkflowViewTurn | null
  batch: (WorkflowViewTurn & { phase: TurnPhase })[]
  error: string | null
}

export interface WorkflowHost {
  readonly context: Context
  readonly store: Store
  readonly engine: EngineForExecutor
  readonly effects: Effects
  readonly sessions: Sessions
  readonly slots: WorkerSlots
  readonly lifetime: AbortSignal
  readonly stateDir: string
  gitIdentity(): { login: string; noreply: string }
  paused(): boolean
  closing(): boolean
  authorize(ticketId: string): void
  prepareDirectory(ticket: Ticket, signal: AbortSignal): Promise<void>
}

export interface WorkflowPort extends Executor {
  report(binding: StepBinding, args: StepReport, signal: AbortSignal): Receipt
  decide(ticketId: string, args: HumanDecision): Receipt
  submitDecision(ticketId: string, raw: unknown): { accepted: true }
  view(ticketId: string): WorkflowView
  launch(payload: StepLaunch, key?: string): Promise<void>
  rejectWrite(binding: StepBinding, path: string): void
  runningIds(): string[]
  slotIds(): string[]
  install(): void
  resume(): Promise<void>
  shutdown(): Promise<void>
  dispose(): void
}
