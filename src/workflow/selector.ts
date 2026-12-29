/** Independent executor selection with review_of hard constraints and model_hint preferences. */
import type { RoleModel } from '../policy.ts'
import type { Step } from './schema.ts'
import type { State } from './router.ts'

export interface Identity {
  readonly agent: string
  readonly route: Readonly<RoleModel>
}

export interface Candidate extends Identity {
  readonly hints: readonly string[]
}

export type Selection =
  | { ok: true; candidate: Candidate }
  | { ok: false; reason: 'missing_review'; step: string }
  | { ok: false; reason: 'no_candidate' | 'no_independent_candidate' }

function sameIdentity(a: Identity, b: Identity): boolean {
  return a.agent === b.agent
    && a.route.provider === b.route.provider
    && a.route.model === b.route.model
}

/** Choose an eligible candidate for `step`, enforcing `review_of` independence before `model_hint`. */
export function selectExecutor(
  step: Step,
  completed: State['completed'],
  identities: ReadonlyMap<number, Identity>,
  candidates: readonly Candidate[],
): Selection {
  const excluded: Identity[] = []
  const reviewOf = step.options?.review_of
  if (reviewOf) {
    for (const ref of reviewOf) {
      const report = completed.get(ref)
      const identity = report ? identities.get(report.round) : undefined
      if (!identity) return { ok: false, reason: 'missing_review', step: ref }
      excluded.push(identity)
    }
  }

  if (candidates.length === 0) return { ok: false, reason: 'no_candidate' }

  const eligible = excluded.length === 0
    ? candidates
    : candidates.filter(candidate => !excluded.some(item => sameIdentity(candidate, item)))
  if (eligible.length === 0) return { ok: false, reason: 'no_independent_candidate' }

  const hint = step.options?.model_hint
  if (hint !== undefined) {
    const preferred = eligible.find(candidate => candidate.hints.includes(hint))
    if (preferred) return { ok: true, candidate: preferred }
  }
  return { ok: true, candidate: eligible[0]! }
}
