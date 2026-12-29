/** Workflow graph model, allowed path lexical checks, and static topology validation. */
import type { Definition, Step } from './schema.ts'

export type StepId = string
export type End = 'done' | 'dropped'
export type Route =
  | { readonly kind: 'forward'; readonly targets: readonly StepId[] }
  | { readonly kind: 'end'; readonly end: End }
  | { readonly kind: 'back'; readonly target: StepId; readonly limit: number }

export interface Node {
  readonly step: Step
  readonly incoming: readonly StepId[]
  readonly outgoing: readonly StepId[]
  readonly routes: ReadonlyMap<string | undefined, Route>
}

export interface Graph {
  readonly definition: Definition
  readonly entry: StepId
  readonly nodes: ReadonlyMap<StepId, Node>
}

export interface Issue { path: (string | number)[]; message: string }
export type Inspection =
  | { ok: true; graph: Graph }
  | { ok: false; issues: Issue[] }

/** Check whether a workflow `allowed_paths` pattern satisfies the Phase 1 lexical constraints. */
export function allowedPath(path: string): boolean {
  if (!path || path !== path.trim() || path.startsWith('!') ||
      path.startsWith('~') || /[\\:{}\u0000-\u001f\u007f]/u.test(path)) return false
  return path.split('/').every(part =>
    !!part && part === part.trim() && part !== '.' && part !== '..' &&
    (part === '**' || !part.includes('**')))
}

function forwardReachable(start: StepId, outgoing: ReadonlyMap<StepId, ReadonlySet<StepId>>): Set<StepId> {
  const visited = new Set<StepId>([start])
  const queue: StepId[] = [start]
  for (let head = 0; head < queue.length; head++) {
    const current = queue[head]!
    const targets = outgoing.get(current)
    if (!targets) continue
    for (const next of targets) {
      if (!visited.has(next)) {
        visited.add(next)
        queue.push(next)
      }
    }
  }
  return visited
}

/** Validate static workflow graph invariants and compile a read-only routing graph. */
export function inspectGraph(def: Definition): Inspection {
  const issues: Issue[] = []
  if (def.steps.length === 0) {
    return { ok: false, issues: [{ path: ['steps'], message: 'Workflow must have at least one step' }] }
  }

  // Phase 1: index step ids and verify local uniqueness and mode/field exclusivity.
  const indexById = new Map<StepId, number>()
  let hasDuplicateId = false
  for (let i = 0; i < def.steps.length; i++) {
    const step = def.steps[i]!
    if (indexById.has(step.id)) {
      hasDuplicateId = true
      issues.push({ path: ['steps', i, 'id'], message: `Duplicate step id "${step.id}"` })
    } else {
      indexById.set(step.id, i)
    }

    if (step.mode === 'input' && step.options !== undefined) {
      issues.push({ path: ['steps', i, 'options'], message: 'Input steps cannot declare options' })
    }
    if (step.mode !== 'input' && step.input !== undefined) {
      issues.push({ path: ['steps', i, 'input'], message: 'Only input steps may declare input' })
    }

    if (step.input?.choices) {
      const seen = new Set<string>()
      for (let c = 0; c < step.input.choices.length; c++) {
        const choice = step.input.choices[c]!
        if (seen.has(choice)) {
          issues.push({ path: ['steps', i, 'input', 'choices', c], message: `Duplicate choice "${choice}"` })
        } else {
          seen.add(choice)
        }
      }
    }

    if (step.options?.review_of) {
      const seen = new Set<string>()
      for (let r = 0; r < step.options.review_of.length; r++) {
        const ref = step.options.review_of[r]!
        if (seen.has(ref)) {
          issues.push({ path: ['steps', i, 'options', 'review_of', r], message: `Duplicate review_of target "${ref}"` })
        } else {
          seen.add(ref)
        }
      }
    }

    if (step.options?.allowed_paths) {
      const seen = new Set<string>()
      for (let p = 0; p < step.options.allowed_paths.length; p++) {
        const entry = step.options.allowed_paths[p]!
        if (seen.has(entry)) {
          issues.push({ path: ['steps', i, 'options', 'allowed_paths', p], message: `Duplicate allowed_paths entry "${entry}"` })
        } else {
          seen.add(entry)
        }
      }
    }

    if ('next' in step && Array.isArray(step.next)) {
      const seen = new Set<string>()
      for (let k = 0; k < step.next.length; k++) {
        const target = step.next[k]!
        if (seen.has(target)) {
          issues.push({ path: ['steps', i, 'next', k], message: `Duplicate parallel target "${target}"` })
        } else {
          seen.add(target)
        }
      }
    }

    if ('branches' in step) {
      const seenLabels = new Set<string>()
      for (let b = 0; b < step.branches.length; b++) {
        const branch = step.branches[b]!
        if (seenLabels.has(branch.label)) {
          issues.push({ path: ['steps', i, 'branches', b, 'label'], message: `Duplicate branch label "${branch.label}"` })
        } else {
          seenLabels.add(branch.label)
        }
        if ('to' in branch && Array.isArray(branch.to)) {
          const seenTargets = new Set<string>()
          for (let k = 0; k < branch.to.length; k++) {
            const target = branch.to[k]!
            if (seenTargets.has(target)) {
              issues.push({ path: ['steps', i, 'branches', b, 'to', k], message: `Duplicate parallel target "${target}"` })
            } else {
              seenTargets.add(target)
            }
          }
        }
      }
    }
  }

  if (hasDuplicateId) return { ok: false, issues }

  // Phase 2: resolve targets and classify routes by declaration index.
  const routesByStep = new Map<StepId, Map<string | undefined, Route>>()
  const outgoing = new Map<StepId, Set<StepId>>()
  const incoming = new Map<StepId, Set<StepId>>()
  const endSources: StepId[] = []
  const backChecks: { stepIndex: number; branchIndex: number; source: StepId; target: StepId }[] = []
  const reviewChecks: { stepIndex: number; reviewIndex: number; source: StepId; target: StepId }[] = []
  let hasBrokenEdge = false

  for (const step of def.steps) {
    routesByStep.set(step.id, new Map())
    outgoing.set(step.id, new Set())
    incoming.set(step.id, new Set())
  }

  for (let i = 0; i < def.steps.length; i++) {
    const step = def.steps[i]!
    const stepRoutes = routesByStep.get(step.id)!
    const stepOutgoing = outgoing.get(step.id)!

    if ('next' in step) {
      if (step.next === 'done' || step.next === 'dropped') {
        stepRoutes.set(undefined, { kind: 'end', end: step.next })
        endSources.push(step.id)
      } else if (typeof step.next === 'string') {
        const targetIndex = indexById.get(step.next)
        if (targetIndex === undefined) {
          hasBrokenEdge = true
          issues.push({ path: ['steps', i, 'next'], message: `Unknown target step "${step.next}"` })
        } else if (targetIndex <= i) {
          hasBrokenEdge = true
          issues.push({ path: ['steps', i, 'next'], message: `next target "${step.next}" must point to a later step` })
        } else {
          stepRoutes.set(undefined, { kind: 'forward', targets: [step.next] })
          stepOutgoing.add(step.next)
          incoming.get(step.next)!.add(step.id)
        }
      } else {
        let valid = true
        for (let k = 0; k < step.next.length; k++) {
          const target = step.next[k]!
          const targetIndex = indexById.get(target)
          if (targetIndex === undefined) {
            valid = false
            hasBrokenEdge = true
            issues.push({ path: ['steps', i, 'next', k], message: `Unknown target step "${target}"` })
          } else if (targetIndex <= i) {
            valid = false
            hasBrokenEdge = true
            issues.push({ path: ['steps', i, 'next', k], message: `Parallel next target "${target}" must point to a later step` })
          }
        }
        if (valid) {
          stepRoutes.set(undefined, { kind: 'forward', targets: [...step.next] })
          for (const target of step.next) {
            stepOutgoing.add(target)
            incoming.get(target)!.add(step.id)
          }
        }
      }
    } else {
      let hasEndRoute = false
      for (let b = 0; b < step.branches.length; b++) {
        const branch = step.branches[b]!
        if ('end' in branch) {
          hasEndRoute = true
          if (!stepRoutes.has(branch.label)) {
            stepRoutes.set(branch.label, { kind: 'end', end: branch.end })
          }
        } else if (typeof branch.to === 'string') {
          const targetIndex = indexById.get(branch.to)
          if (targetIndex === undefined) {
            hasBrokenEdge = true
            issues.push({ path: ['steps', i, 'branches', b, 'to'], message: `Unknown target step "${branch.to}"` })
          } else if (targetIndex > i) {
            if (branch.limit !== undefined) {
              issues.push({ path: ['steps', i, 'branches', b, 'limit'], message: 'Forward branch cannot specify limit' })
            }
            if (!stepRoutes.has(branch.label)) {
              stepRoutes.set(branch.label, { kind: 'forward', targets: [branch.to] })
            }
            stepOutgoing.add(branch.to)
            incoming.get(branch.to)!.add(step.id)
          } else {
            const limit = branch.limit ?? def.limits.send_back
            if (!stepRoutes.has(branch.label)) {
              stepRoutes.set(branch.label, { kind: 'back', target: branch.to, limit })
            }
            if (targetIndex < i) {
              backChecks.push({ stepIndex: i, branchIndex: b, source: step.id, target: branch.to })
            }
          }
        } else {
          if (branch.limit !== undefined) {
            issues.push({ path: ['steps', i, 'branches', b, 'limit'], message: 'Parallel branch cannot specify limit' })
          }
          let valid = true
          for (let k = 0; k < branch.to.length; k++) {
            const target = branch.to[k]!
            const targetIndex = indexById.get(target)
            if (targetIndex === undefined) {
              valid = false
              hasBrokenEdge = true
              issues.push({ path: ['steps', i, 'branches', b, 'to', k], message: `Unknown target step "${target}"` })
            } else if (targetIndex <= i) {
              valid = false
              hasBrokenEdge = true
              issues.push({ path: ['steps', i, 'branches', b, 'to', k], message: `Parallel branch target "${target}" must point to a later step` })
            }
          }
          if (valid) {
            if (!stepRoutes.has(branch.label)) {
              stepRoutes.set(branch.label, { kind: 'forward', targets: [...branch.to] })
            }
            for (const target of branch.to) {
              stepOutgoing.add(target)
              incoming.get(target)!.add(step.id)
            }
          }
        }
      }
      if (hasEndRoute) endSources.push(step.id)
    }

    if (step.options?.review_of) {
      const seen = new Set<string>()
      for (let r = 0; r < step.options.review_of.length; r++) {
        const ref = step.options.review_of[r]!
        if (seen.has(ref)) continue
        seen.add(ref)
        const refIndex = indexById.get(ref)
        if (refIndex === undefined) {
          issues.push({ path: ['steps', i, 'options', 'review_of', r], message: `Unknown review_of step "${ref}"` })
        } else if (refIndex === i) {
          issues.push({ path: ['steps', i, 'options', 'review_of', r], message: `Step "${step.id}" cannot review itself` })
        } else if (def.steps[refIndex]!.mode === 'input') {
          issues.push({ path: ['steps', i, 'options', 'review_of', r], message: `review_of target "${ref}" cannot be an input step` })
        } else {
          reviewChecks.push({ stepIndex: i, reviewIndex: r, source: step.id, target: ref })
        }
      }
    }
  }

  // Phase 3: verify forward reachability from entry and backward reachability from end routes.
  const entry = def.steps[0]!.id
  if (!hasBrokenEdge) {
    const fromEntry = forwardReachable(entry, outgoing)
    for (let i = 0; i < def.steps.length; i++) {
      const step = def.steps[i]!
      if (!fromEntry.has(step.id)) {
        issues.push({ path: ['steps', i, 'id'], message: `Step "${step.id}" is not reachable from entry "${entry}"` })
      }
    }

    const toEnd = new Set<StepId>(endSources)
    const queue: StepId[] = [...endSources]
    for (let head = 0; head < queue.length; head++) {
      const current = queue[head]!
      const preds = incoming.get(current)
      if (!preds) continue
      for (const pred of preds) {
        if (!toEnd.has(pred)) {
          toEnd.add(pred)
          queue.push(pred)
        }
      }
    }
    for (let i = 0; i < def.steps.length; i++) {
      const step = def.steps[i]!
      if (!toEnd.has(step.id)) {
        issues.push({ path: ['steps', i, 'id'], message: `Step "${step.id}" has no forward path to an end state` })
      }
    }
  }

  // Phase 4: verify non-self back targets and review_of targets are forward ancestors.
  if (!hasBrokenEdge) {
    const reachCache = new Map<StepId, Set<StepId>>()
    const reaches = (from: StepId, to: StepId): boolean => {
      let set = reachCache.get(from)
      if (!set) {
        set = forwardReachable(from, outgoing)
        reachCache.set(from, set)
      }
      return set.has(to)
    }

    for (const check of backChecks) {
      if (!reaches(check.target, check.source)) {
        issues.push({
          path: ['steps', check.stepIndex, 'branches', check.branchIndex, 'to'],
          message: `Back target "${check.target}" cannot reach "${check.source}" along forward edges`,
        })
      }
    }

    for (const check of reviewChecks) {
      if (!reaches(check.target, check.source)) {
        issues.push({
          path: ['steps', check.stepIndex, 'options', 'review_of', check.reviewIndex],
          message: `review_of target "${check.target}" is not a forward ancestor of "${check.source}"`,
        })
      }
    }
  }

  if (issues.length > 0) return { ok: false, issues }

  const nodes = new Map<StepId, Node>()
  for (const step of def.steps) {
    nodes.set(step.id, {
      step,
      incoming: [...incoming.get(step.id)!],
      outgoing: [...outgoing.get(step.id)!],
      routes: routesByStep.get(step.id)!,
    })
  }
  return { ok: true, graph: { definition: def, entry, nodes } }
}
