/** Pure deterministic batch-settled workflow step router. */
import type { End, Graph, StepId } from './model.ts'

export interface Turn {
  readonly step: StepId
  readonly round: number
}

export interface Report extends Turn { readonly label?: string }

export type Event =
  | { readonly kind: 'reported'; readonly report: Report }
  | { readonly kind: 'abort' }

export type Status =
  | { kind: 'running' }
  | { kind: End }
  | { kind: 'aborted' }
  | { kind: 'limited'; by: 'max_rounds' }
  | { kind: 'limited'; by: 'send_back'; step: StepId; label: string }
  | { kind: 'blocked'; by: 'inactive_back'; step: StepId; target: StepId }

export interface State {
  readonly status: Status
  readonly rounds: number
  readonly batch: readonly Turn[]
  readonly received: readonly Report[]
  readonly completed: ReadonlyMap<StepId, Report>
  readonly backs: ReadonlyMap<StepId, ReadonlyMap<string, number>>
}

export interface Change {
  readonly state: State
  readonly start: readonly Turn[]
  readonly cancel: readonly Turn[]
}

export type Refusal = 'closed' | 'not_active' | 'duplicate' | 'invalid_label'

export type Transition = Change & (
  | { ok: true }
  | { ok: false; reason: Refusal }
)

type NodeScanState = 'completed' | 'skipped' | 'pending'

function schedule(
  graph: Graph,
  rounds: number,
  completed: ReadonlyMap<StepId, Report>,
  backs: ReadonlyMap<StepId, ReadonlyMap<string, number>>,
): Change {
  const scanState = new Map<StepId, NodeScanState>()
  const selectedTargets = new Map<StepId, ReadonlySet<StepId>>()
  const ready: StepId[] = []
  let waitingCount = 0

  for (const [id, node] of graph.nodes) {
    let reachable: boolean
    if (id === graph.entry) {
      reachable = true
    } else {
      let hasUndecided = false
      let hasSelected = false
      for (const pred of node.incoming) {
        const predState = scanState.get(pred)
        if (predState === 'pending') {
          hasUndecided = true
        } else if (predState === 'completed') {
          if (selectedTargets.get(pred)?.has(id)) hasSelected = true
        }
      }
      if (hasUndecided) {
        waitingCount++
        scanState.set(id, 'pending')
        continue
      }
      reachable = hasSelected
    }

    if (!reachable) {
      scanState.set(id, 'skipped')
      continue
    }

    const done = completed.get(id)
    if (done) {
      scanState.set(id, 'completed')
      const route = node.routes.get(done.label)
      if (route?.kind === 'forward') {
        selectedTargets.set(id, new Set(route.targets))
      }
    } else {
      ready.push(id)
      scanState.set(id, 'pending')
    }
  }

  if (ready.length === 0) {
    if (waitingCount > 0) {
      throw new Error('Workflow invariant violated: waiting steps remain with no ready step')
    }
    return {
      state: { status: { kind: 'done' }, rounds, batch: [], received: [], completed, backs },
      start: [],
      cancel: [],
    }
  }

  const nextSteps = ready.slice(0, graph.definition.limits.parallel)
  const limit = graph.definition.limits.max_rounds ?? Number.MAX_SAFE_INTEGER
  if (nextSteps.length > limit - rounds) {
    return {
      state: { status: { kind: 'limited', by: 'max_rounds' }, rounds, batch: [], received: [], completed, backs },
      start: [],
      cancel: [],
    }
  }

  const batch: Turn[] = nextSteps.map((step, index) => ({ step, round: rounds + index + 1 }))
  const nextRounds = rounds + batch.length
  return {
    state: { status: { kind: 'running' }, rounds: nextRounds, batch, received: [], completed, backs },
    start: batch,
    cancel: [],
  }
}

function hasActiveForwardPath(graph: Graph, completed: State['completed'], from: StepId, to: StepId): boolean {
  const visited = new Set<StepId>([from])
  const queue: StepId[] = [from]
  for (let head = 0; head < queue.length; head++) {
    const current = queue[head]!
    const done = completed.get(current)
    if (!done) continue
    const route = graph.nodes.get(current)?.routes.get(done.label)
    if (route?.kind !== 'forward') continue
    for (const next of route.targets) {
      if (next === to) return true
      if (!visited.has(next)) {
        visited.add(next)
        queue.push(next)
      }
    }
  }
  return false
}

function staticForwardClosure(graph: Graph, roots: readonly StepId[]): Set<StepId> {
  const visited = new Set<StepId>(roots)
  const queue: StepId[] = [...roots]
  for (let head = 0; head < queue.length; head++) {
    const current = queue[head]!
    const node = graph.nodes.get(current)
    if (!node) continue
    for (const next of node.outgoing) {
      if (!visited.has(next)) {
        visited.add(next)
        queue.push(next)
      }
    }
  }
  return visited
}

/** Initialize a workflow run and return the initial batch starting at the graph entry. */
export function begin(graph: Graph): Change {
  return schedule(graph, 0, new Map(), new Map())
}

/** Apply one report or abort event to a workflow run state without mutating inputs. */
export function advance(graph: Graph, state: State, event: Event): Transition {
  if (state.status.kind !== 'running') {
    return { ok: false, reason: 'closed', state, start: [], cancel: [] }
  }

  if (event.kind === 'abort') {
    const cancel = state.batch.filter(turn =>
      !state.received.some(item => item.step === turn.step && item.round === turn.round))
    return {
      ok: true,
      state: {
        status: { kind: 'aborted' },
        rounds: state.rounds,
        batch: [],
        received: [],
        completed: state.completed,
        backs: state.backs,
      },
      start: [],
      cancel,
    }
  }

  const { report } = event
  const active = state.batch.some(turn => turn.step === report.step && turn.round === report.round)
  if (!active) {
    return { ok: false, reason: 'not_active', state, start: [], cancel: [] }
  }

  const duplicate = state.received.some(item => item.step === report.step && item.round === report.round)
  if (duplicate) {
    return { ok: false, reason: 'duplicate', state, start: [], cancel: [] }
  }

  const node = graph.nodes.get(report.step)
  if (!node) {
    return { ok: false, reason: 'not_active', state, start: [], cancel: [] }
  }
  if (!node.routes.has(report.label)) {
    return { ok: false, reason: 'invalid_label', state, start: [], cancel: [] }
  }

  const stored: Report = report.label === undefined
    ? { step: report.step, round: report.round }
    : { step: report.step, round: report.round, label: report.label }

  const receivedByTurn = new Map<string, Report>(
    state.received.map(item => [`${item.step}#${item.round}`, item]),
  )
  receivedByTurn.set(`${stored.step}#${stored.round}`, stored)
  const nextReceived = state.batch
    .map(turn => receivedByTurn.get(`${turn.step}#${turn.round}`))
    .filter((item): item is Report => item !== undefined)

  if (nextReceived.length < state.batch.length) {
    return {
      ok: true,
      state: { ...state, received: nextReceived },
      start: [],
      cancel: [],
    }
  }

  // Batch is complete; resolve routes in declaration order (same as batch order).
  const settled = nextReceived.map(item => ({
    report: item,
    route: graph.nodes.get(item.step)!.routes.get(item.label)!,
  }))

  // Priority 1: any dropped terminates the whole run.
  if (settled.some(({ route }) => route.kind === 'end' && route.end === 'dropped')) {
    return {
      ok: true,
      state: {
        status: { kind: 'dropped' },
        rounds: state.rounds,
        batch: [],
        received: [],
        completed: state.completed,
        backs: state.backs,
      },
      start: [],
      cancel: [],
    }
  }

  // Priority 2: every non-self back must trace an active forward path in completed.
  for (const { report: item, route } of settled) {
    if (route.kind !== 'back' || route.target === item.step) continue
    if (!hasActiveForwardPath(graph, state.completed, route.target, item.step)) {
      return {
        ok: true,
        state: {
          status: { kind: 'blocked', by: 'inactive_back', step: item.step, target: route.target },
          rounds: state.rounds,
          batch: [],
          received: [],
          completed: state.completed,
          backs: state.backs,
        },
        start: [],
        cancel: [],
      }
    }
  }

  // Priority 3: every back must remain within its per-edge limit.
  for (const { report: item, route } of settled) {
    if (route.kind !== 'back') continue
    const label = item.label!
    const used = state.backs.get(item.step)?.get(label) ?? 0
    if (used >= route.limit) {
      return {
        ok: true,
        state: {
          status: { kind: 'limited', by: 'send_back', step: item.step, label },
          rounds: state.rounds,
          batch: [],
          received: [],
          completed: state.completed,
          backs: state.backs,
        },
        start: [],
        cancel: [],
      }
    }
  }

  // Commit non-back results, increment back counters, and invalidate affected forward closures.
  const nextCompleted = new Map(state.completed)
  const backTargets: StepId[] = []
  let nextBacks: ReadonlyMap<StepId, ReadonlyMap<string, number>> = state.backs
  let mutableBacks: Map<StepId, Map<string, number>> | undefined

  for (const { report: item, route } of settled) {
    if (route.kind === 'back') {
      if (!mutableBacks) {
        mutableBacks = new Map<StepId, Map<string, number>>()
        for (const [k, v] of state.backs) mutableBacks.set(k, new Map(v))
        nextBacks = mutableBacks
      }
      const label = item.label!
      const stepBacks = mutableBacks.get(item.step) ?? new Map<string, number>()
      stepBacks.set(label, (stepBacks.get(label) ?? 0) + 1)
      mutableBacks.set(item.step, stepBacks)
      backTargets.push(route.target)
    } else {
      nextCompleted.set(item.step, item)
    }
  }

  if (backTargets.length > 0) {
    for (const id of staticForwardClosure(graph, backTargets)) {
      nextCompleted.delete(id)
    }
  }

  return { ok: true, ...schedule(graph, state.rounds, nextCompleted, nextBacks) }
}
