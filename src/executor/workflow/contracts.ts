/** Workflow runtime contracts, catalog loading, capability validation, and router state codecs. */
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { z } from 'zod'
import type { Context } from '@deepseek-ai/cordis'
import { key, type Assignment, type EngineForExecutor, type Executor, type Ticket } from '../../core/index.ts'
import { RoleModelSchema } from '../../policy.ts'
import type { Graph } from '../../workflow/model.ts'
import type { State } from '../../workflow/router.ts'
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
const base = {
  id: token,
  source: token,
  cap: z.enum(['read-only', 'accept-edits']),
  candidates: z.array(CandidateSchema).min(1),
}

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
  batch: z.array(Turn).max(1),
  received: z.array(Report).max(0),
  completed: z.array(Report),
  backs: z.array(z.tuple([token, z.array(z.tuple([token, n]))])),
})

/** Raised when a management HTTP workflow request is missing, malformed, or conflicts with current state. */
export class WorkflowError extends Error {
  constructor(readonly status: 400 | 404 | 409, message: string) { super(message) }
}

/** Raised when an optimistic concurrency check on `workflow_runs.revision` fails inside a transaction. */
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

/** Effective Phase 2 permission intersecting catalog `cap` with the step's optional permission. */
export function effectivePermission(cap: 'read-only' | 'accept-edits', step: Step): 'read-only' | 'accept-edits' {
  if (cap === 'read-only') return 'read-only'
  const perm = step.options?.permission
  if (perm === 'read-only' || perm === 'ask') return 'read-only'
  return 'accept-edits'
}

/** Verify that a compiled workflow plan uses only Phase 2 serial capabilities. */
export function validatePlanCapabilities(plan: Plan, label?: string): void {
  const prefix = label ? `${label}: ` : `workflow "${plan.id}": `
  for (const [stepId, node] of plan.definition.nodes) {
    const { step } = node
    if (step.mode === 'collab') {
      throw new Error(`${prefix}steps.${stepId}.mode "collab" is not supported in Phase 2`)
    }
    if (step.input?.allow_attachments === true) {
      throw new Error(`${prefix}steps.${stepId}.input.allow_attachments is not supported in Phase 2`)
    }
    if (step.options?.allowed_paths?.length && effectivePermission(plan.cap, step) !== 'read-only') {
      throw new Error(`${prefix}steps.${stepId}.options.allowed_paths cannot be enforced on editable steps in Phase 2`)
    }
    for (const [routeLabel, route] of node.routes) {
      if (route.kind === 'forward' && route.targets.length > 1) {
        const where = routeLabel === undefined ? 'next' : `branches["${routeLabel}"]`
        throw new Error(`${prefix}steps.${stepId}.${where} has parallel targets [${route.targets.join(', ')}], which are not supported in Phase 2`)
      }
    }
  }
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

/** Load and validate `<stateDir>/workflows.json`; returns an empty map when the file does not exist. */
export function loadWorkflowCatalog(stateDir: string): ReadonlyMap<string, Plan> {
  const path = join(stateDir, 'workflows.json')
  let rawText: string
  try {
    rawText = readFileSync(path, 'utf8')
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return new Map()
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

  const bySource = new Map<string, Plan>()
  const seenIds = new Set<string>()
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i]!
    const label = `${path}[${i}] (id="${entry.id}")`
    if (seenIds.has(entry.id)) {
      throw new Error(`${label}: duplicate workflow id "${entry.id}"`)
    }
    seenIds.add(entry.id)
    if (bySource.has(entry.source)) {
      throw new Error(`${label}: duplicate source "${entry.source}" (at most one workflow per source)`)
    }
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

/** Encode a router `State` into the serial wire representation validated by `WireState`. */
export function encode(s: State): z.infer<typeof WireState> {
  return WireState.parse({
    ...s,
    completed: [...s.completed.values()],
    backs: [...s.backs].map(([id, counts]) => [id, [...counts]]),
  })
}

/** Decode and validate a wire router state, optionally checking step ids and labels against `graph`. */
export function decode(raw: unknown, graph?: Graph): State {
  let v: z.infer<typeof WireState>
  try {
    v = WireState.parse(raw)
  } catch (error) {
    throw new WorkflowCorruptError(`Invalid workflow state: ${error instanceof Error ? error.message : String(error)}`, { cause: error })
  }

  if (v.status.kind === 'running' && v.batch.length !== 1) {
    throw new WorkflowCorruptError(`Running workflow state must have exactly 1 active turn in batch (got ${v.batch.length})`)
  }
  if (v.status.kind !== 'running' && v.batch.length !== 0) {
    throw new WorkflowCorruptError(`Terminal workflow state (${v.status.kind}) cannot have active batch turns`)
  }

  const seenRounds = new Set<number>()
  for (const turn of v.batch) {
    if (turn.round > v.rounds) {
      throw new WorkflowCorruptError(`Active turn round ${turn.round} exceeds state.rounds (${v.rounds})`)
    }
    if (seenRounds.has(turn.round)) {
      throw new WorkflowCorruptError(`Duplicate round ${turn.round} in workflow state`)
    }
    seenRounds.add(turn.round)
    if (graph && !graph.nodes.has(turn.step)) {
      throw new WorkflowCorruptError(`Unknown active step "${turn.step}"`)
    }
  }

  const completed = new Map<string, { readonly step: string; readonly round: number; readonly label?: string }>()
  for (const report of v.completed) {
    if (completed.has(report.step)) {
      throw new WorkflowCorruptError(`Duplicate completed key "${report.step}"`)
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
    received: [],
    completed,
    backs,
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

export interface WorkflowStore {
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

export interface WorkflowView {
  lastOutput: StepReport | null
  assignment_id: string
  workflow_id: string
  phase: Run['phase']
  revision: number
  current: {
    step: string
    round: number
    prompt: string
    choices: string[]
    required: boolean
    outcomes: string[]
    back: string[]
    output: StepReport | null
    session_id: string | null
  } | null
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
  paused(): boolean
  closing(): boolean
  prepareDirectory(ticket: Ticket, signal: AbortSignal): Promise<void>
}

export interface WorkflowPort extends Executor {
  start(ticket: Ticket, assignment: Assignment): void
  deliver(ticket: Ticket, assignment: Assignment): void
  stop(ticket: Ticket, assignment: Assignment, reason: string): void
  report(binding: StepBinding, args: StepReport, signal: AbortSignal): Receipt
  decide(ticketId: string, args: HumanDecision): Receipt
  install(): void
  resume(): Promise<void>
  shutdown(): Promise<void>
  dispose(): void
  runningIds(): string[]
}
