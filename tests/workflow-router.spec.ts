import { describe, expect, it } from 'vitest'
import { advance, begin, type State } from '../src/workflow/router.ts'
import { parseWorkflowYaml, WorkflowSchema, type WorkflowInput } from '../src/workflow/schema.ts'

const SECTION_3_YAML = `
format: 2
name: 双路核对
description: 修改后并行检查，再独立评审
limits: { send_back: 3, parallel: 2, max_rounds: 8 }
steps:
  - id: fix
    name: 修改
    prompt: 修复缺陷
    options:
      allowed_paths: ["src/**", "tests/**/*.spec.ts"]
    next: [types, unit]
  - { id: types, name: 类型, prompt: 核对类型, next: review }
  - { id: unit, name: 测试, prompt: 核对用例, next: review }
  - id: review
    name: 评审
    prompt: 根据两份结果作判断
    options: { review_of: [fix], model_hint: careful, permission: read-only }
    branches:
      - { label: 通过, end: done }
      - { label: 返工, to: fix, limit: 1 }
      - { label: 放弃, end: dropped }
`

function workflow(steps: WorkflowInput['steps'], limits?: WorkflowInput['limits']) {
  return WorkflowSchema.parse({
    format: 2,
    name: 'Router test',
    description: 'Deterministic routing',
    ...(limits ? { limits } : {}),
    steps,
  })
}

function report(graph: ReturnType<typeof workflow>, state: State, step: string, round: number, label?: string) {
  return advance(graph, state, {
    kind: 'reported',
    report: label === undefined ? { step, round } : { step, round, label },
  })
}

describe('workflow deterministic router', () => {
  it('routes single-step, serial, and conditional workflows and rejects invalid events without mutating state', () => {
    const single = workflow([{ id: 'only', name: 'Only', prompt: 'P', next: 'done' }])
    const started = begin(single)
    expect(started.start).toEqual([{ step: 'only', round: 1 }])
    expect(started.state.rounds).toBe(1)

    // Extra label on `next` step is refused with identical state reference.
    const extraLabel = report(single, started.state, 'only', 1, 'ok')
    expect(extraLabel).toEqual({ ok: false, reason: 'invalid_label', state: started.state, start: [], cancel: [] })
    expect(extraLabel.state).toBe(started.state)

    // Unknown step / wrong round is refused.
    const unknownStep = report(single, started.state, 'other', 1)
    expect(unknownStep.ok).toBe(false)
    if (!unknownStep.ok) expect(unknownStep.reason).toBe('not_active')
    expect(unknownStep.state).toBe(started.state)

    const wrongRound = report(single, started.state, 'only', 2)
    expect(wrongRound.ok).toBe(false)
    if (!wrongRound.ok) expect(wrongRound.reason).toBe('not_active')

    const finished = report(single, started.state, 'only', 1)
    expect(finished.ok).toBe(true)
    expect(finished.state.status).toEqual({ kind: 'done' })
    expect(finished.start).toEqual([])

    // Events after terminal state are refused as closed.
    const closed = report(single, finished.state, 'only', 1)
    expect(closed).toEqual({ ok: false, reason: 'closed', state: finished.state, start: [], cancel: [] })
    expect(closed.state).toBe(finished.state)
    const closedAbort = advance(single, finished.state, { kind: 'abort' })
    expect(closedAbort.ok).toBe(false)
    if (!closedAbort.ok) expect(closedAbort.reason).toBe('closed')

    // Conditional branching with exact case-sensitive label matching.
    const branched = workflow([
      {
        id: 'decide', name: 'Decide', prompt: 'P',
        branches: [
          { label: 'Single', to: 'leaf' },
          { label: 'Fork', to: ['arm-a', 'arm-b'] },
          { label: 'Drop', end: 'dropped' },
        ],
      },
      { id: 'leaf', name: 'Leaf', prompt: 'P', next: 'done' },
      { id: 'arm-a', name: 'Arm A', prompt: 'P', next: 'done' },
      { id: 'arm-b', name: 'Arm B', prompt: 'P', next: 'done' },
    ])
    const b0 = begin(branched)
    const missingLabel = report(branched, b0.state, 'decide', 1)
    expect(missingLabel.ok).toBe(false)
    if (!missingLabel.ok) expect(missingLabel.reason).toBe('invalid_label')
    const wrongCase = report(branched, b0.state, 'decide', 1, 'single')
    expect(wrongCase.ok).toBe(false)
    if (!wrongCase.ok) expect(wrongCase.reason).toBe('invalid_label')

    const toSingle = report(branched, b0.state, 'decide', 1, 'Single')
    expect(toSingle.start).toEqual([{ step: 'leaf', round: 2 }])
    const toFork = report(branched, b0.state, 'decide', 1, 'Fork')
    expect(toFork.start).toEqual([{ step: 'arm-a', round: 2 }, { step: 'arm-b', round: 3 }])
    const toDrop = report(branched, b0.state, 'decide', 1, 'Drop')
    expect(toDrop.state.status).toEqual({ kind: 'dropped' })
    expect(toDrop.start).toEqual([])
  })

  it('executes the Section 3 scenario identically for both parallel report orders and enforces rework budget', () => {
    const graph = parseWorkflowYaml(SECTION_3_YAML)

    for (const unitFirst of [true, false]) {
      const s0 = begin(graph)
      expect(s0.start).toEqual([{ step: 'fix', round: 1 }])
      expect(s0.state.rounds).toBe(1)

      const s1 = report(graph, s0.state, 'fix', 1)
      expect(s1.start).toEqual([{ step: 'types', round: 2 }, { step: 'unit', round: 3 }])
      expect(s1.state.rounds).toBe(3)

      const first = unitFirst
        ? report(graph, s1.state, 'unit', 3)
        : report(graph, s1.state, 'types', 2)
      expect(first.ok).toBe(true)
      expect(first.start).toEqual([])
      expect(first.state.rounds).toBe(3)

      // Duplicate report in the same batch is rejected.
      const dup = unitFirst
        ? report(graph, first.state, 'unit', 3)
        : report(graph, first.state, 'types', 2)
      expect(dup.ok).toBe(false)
      if (!dup.ok) expect(dup.reason).toBe('duplicate')
      expect(dup.state).toBe(first.state)

      const second = unitFirst
        ? report(graph, first.state, 'types', 2)
        : report(graph, first.state, 'unit', 3)
      expect(second.start).toEqual([{ step: 'review', round: 4 }])
      expect(second.state.rounds).toBe(4)

      // First rework sends back to fix#5 and invalidates fix/types/unit.
      const s5 = report(graph, second.state, 'review', 4, '返工')
      expect(s5.start).toEqual([{ step: 'fix', round: 5 }])
      expect(s5.state.rounds).toBe(5)
      expect(s5.state.completed.size).toBe(0)
      expect(s5.state.backs.get('review')?.get('返工')).toBe(1)

      const s6 = report(graph, s5.state, 'fix', 5)
      expect(s6.start).toEqual([{ step: 'types', round: 6 }, { step: 'unit', round: 7 }])
      expect(s6.state.rounds).toBe(7)

      // Late report from old round #2 cannot substitute for #6.
      const stale = report(graph, s6.state, 'types', 2)
      expect(stale.ok).toBe(false)
      if (!stale.ok) expect(stale.reason).toBe('not_active')

      const s7a = report(graph, s6.state, 'types', 6)
      expect(s7a.start).toEqual([])
      const s8 = report(graph, s7a.state, 'unit', 7)
      expect(s8.start).toEqual([{ step: 'review', round: 8 }])
      expect(s8.state.rounds).toBe(8)

      // Passing at round 8 finishes cleanly even at exact max_rounds=8.
      const passed = report(graph, s8.state, 'review', 8, '通过')
      expect(passed.state.status).toEqual({ kind: 'done' })
      expect(passed.state.rounds).toBe(8)

      // Second rework hits edge limit 1 instead of turning into done.
      const limited = report(graph, s8.state, 'review', 8, '返工')
      expect(limited.state.status).toEqual({ kind: 'limited', by: 'send_back', step: 'review', label: '返工' })
      expect(limited.state.rounds).toBe(8)
    }
  })

  it('handles the Section 6.2 counterexample (long/short arm, conditional skip, done arm) in all report orders', () => {
    const graph = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['a', 'b'] },
      { id: 'a', name: 'A', prompt: 'P', next: 'join' },
      {
        id: 'b', name: 'B', prompt: 'P',
        branches: [
          { label: 'direct', to: 'join' },
          { label: 'via', to: 'c' },
          { label: 'stop', end: 'done' },
        ],
      },
      { id: 'c', name: 'C', prompt: 'P', next: 'join' },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ])

    for (const aFirst of [true, false]) {
      const f = report(graph, begin(graph).state, 'fork', 1)
      const pair = (bLabel: string) => {
        const s1 = aFirst ? report(graph, f.state, 'a', 2) : report(graph, f.state, 'b', 3, bLabel)
        return aFirst ? report(graph, s1.state, 'b', 3, bLabel) : report(graph, s1.state, 'a', 2)
      }

      // b -> c: join must wait for c.
      const via = pair('via')
      expect(via.start).toEqual([{ step: 'c', round: 4 }])
      const afterC = report(graph, via.state, 'c', 4)
      expect(afterC.start).toEqual([{ step: 'join', round: 5 }])
      expect(report(graph, afterC.state, 'join', 5).state.status).toEqual({ kind: 'done' })

      // b -> direct: c is excluded, join fires once immediately.
      const direct = pair('direct')
      expect(direct.start).toEqual([{ step: 'join', round: 4 }])
      expect(report(graph, direct.state, 'join', 4).state.status).toEqual({ kind: 'done' })

      // b -> done: only a feeds join, join still fires once.
      const stopped = pair('stop')
      expect(stopped.start).toEqual([{ step: 'join', round: 4 }])
      expect(report(graph, stopped.state, 'join', 4).state.status).toEqual({ kind: 'done' })
    }
  })

  it('batches wide fan-out according to parallel cap and lets dropped win over done in the same batch', () => {
    const wide = workflow([
      { id: 'start', name: 'Start', prompt: 'P', next: ['a', 'b', 'c', 'd'] },
      { id: 'a', name: 'A', prompt: 'P', next: 'end-step' },
      { id: 'b', name: 'B', prompt: 'P', next: 'end-step' },
      { id: 'c', name: 'C', prompt: 'P', next: 'end-step' },
      { id: 'd', name: 'D', prompt: 'P', next: 'end-step' },
      { id: 'end-step', name: 'End', prompt: 'P', next: 'done' },
    ], { parallel: 2 })

    const s1 = report(wide, begin(wide).state, 'start', 1)
    expect(s1.start).toEqual([{ step: 'a', round: 2 }, { step: 'b', round: 3 }])
    const s2 = report(wide, report(wide, s1.state, 'b', 3).state, 'a', 2)
    expect(s2.start).toEqual([{ step: 'c', round: 4 }, { step: 'd', round: 5 }])
    const s3 = report(wide, report(wide, s2.state, 'c', 4).state, 'd', 5)
    expect(s3.start).toEqual([{ step: 'end-step', round: 6 }])
    expect(report(wide, s3.state, 'end-step', 6).state.status).toEqual({ kind: 'done' })

    // Same-batch done + dropped => whole run dropped; done + forward => other arm continues.
    const mixed = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['left', 'right'] },
      {
        id: 'left', name: 'Left', prompt: 'P',
        branches: [
          { label: 'done', end: 'done' },
          { label: 'drop', end: 'dropped' },
        ],
      },
      {
        id: 'right', name: 'Right', prompt: 'P',
        branches: [
          { label: 'go', to: 'tail' },
          { label: 'done', end: 'done' },
        ],
      },
      { id: 'tail', name: 'Tail', prompt: 'P', next: 'done' },
    ])
    const m1 = report(mixed, begin(mixed).state, 'fork', 1)
    const doneAndContinue = report(mixed, report(mixed, m1.state, 'left', 2, 'done').state, 'right', 3, 'go')
    expect(doneAndContinue.start).toEqual([{ step: 'tail', round: 4 }])
    expect(report(mixed, doneAndContinue.state, 'tail', 4).state.status).toEqual({ kind: 'done' })

    const dropWins = report(mixed, report(mixed, m1.state, 'left', 2, 'drop').state, 'right', 3, 'done')
    expect(dropWins.state.status).toEqual({ kind: 'dropped' })
    expect(dropWins.start).toEqual([])
  })

  it('handles nested fan-out and inner/outer joins once regardless of report order and parallel cap', () => {
    // Nested fork on one arm: fork -> [a, b], a -> [a1, a2], a1/a2 -> ja, ja & b -> join.
    const nested = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['a', 'b'] },
      { id: 'a', name: 'A', prompt: 'P', next: ['a1', 'a2'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'join' },
      { id: 'a1', name: 'A1', prompt: 'P', next: 'ja' },
      { id: 'a2', name: 'A2', prompt: 'P', next: 'ja' },
      { id: 'ja', name: 'JA', prompt: 'P', next: 'join' },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ], { parallel: 2 })

    for (const [abOrder, innerOrder] of [
      [['a', 'b'], ['a1', 'a2']],
      [['b', 'a'], ['a1', 'a2']],
      [['a', 'b'], ['a2', 'a1']],
      [['b', 'a'], ['a2', 'a1']],
    ] as const) {
      let state = report(nested, begin(nested).state, 'fork', 1).state
      expect(state.batch).toEqual([{ step: 'a', round: 2 }, { step: 'b', round: 3 }])

      const abRounds = { a: 2, b: 3 } as const
      const afterFirstAb = report(nested, state, abOrder[0], abRounds[abOrder[0]])
      expect(afterFirstAb.start).toEqual([])
      const afterAb = report(nested, afterFirstAb.state, abOrder[1], abRounds[abOrder[1]])
      expect(afterAb.start).toEqual([{ step: 'a1', round: 4 }, { step: 'a2', round: 5 }])

      const innerRounds = { a1: 4, a2: 5 } as const
      const afterFirstInner = report(nested, afterAb.state, innerOrder[0], innerRounds[innerOrder[0]])
      expect(afterFirstInner.start).toEqual([])
      const afterInner = report(nested, afterFirstInner.state, innerOrder[1], innerRounds[innerOrder[1]])
      expect(afterInner.start).toEqual([{ step: 'ja', round: 6 }])

      const afterJa = report(nested, afterInner.state, 'ja', 6)
      expect(afterJa.start).toEqual([{ step: 'join', round: 7 }])
      const done = report(nested, afterJa.state, 'join', 7)
      expect(done.state.status).toEqual({ kind: 'done' })
      expect(done.state.rounds).toBe(7)
    }

    // Dual nested fan-out exceeding parallel=2: fork -> [a, b], a -> [a1, a2], b -> [b1, b2].
    const dualNested = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['a', 'b'] },
      { id: 'a', name: 'A', prompt: 'P', next: ['a1', 'a2'] },
      { id: 'b', name: 'B', prompt: 'P', next: ['b1', 'b2'] },
      { id: 'a1', name: 'A1', prompt: 'P', next: 'ja' },
      { id: 'a2', name: 'A2', prompt: 'P', next: 'ja' },
      { id: 'b1', name: 'B1', prompt: 'P', next: 'jb' },
      { id: 'b2', name: 'B2', prompt: 'P', next: 'jb' },
      { id: 'ja', name: 'JA', prompt: 'P', next: 'join' },
      { id: 'jb', name: 'JB', prompt: 'P', next: 'join' },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ], { parallel: 2 })

    const d1 = report(dualNested, begin(dualNested).state, 'fork', 1)
    expect(d1.start).toEqual([{ step: 'a', round: 2 }, { step: 'b', round: 3 }])
    const d2 = report(dualNested, report(dualNested, d1.state, 'b', 3).state, 'a', 2)
    expect(d2.start).toEqual([{ step: 'a1', round: 4 }, { step: 'a2', round: 5 }])
    // After a1/a2 complete, ready is [b1, b2, ja] in declaration order; parallel=2 starts [b1, b2] first.
    const d3 = report(dualNested, report(dualNested, d2.state, 'a2', 5).state, 'a1', 4)
    expect(d3.start).toEqual([{ step: 'b1', round: 6 }, { step: 'b2', round: 7 }])
    // After b1/b2 complete, both ja and jb are ready and run in one batch.
    const d4 = report(dualNested, report(dualNested, d3.state, 'b1', 6).state, 'b2', 7)
    expect(d4.start).toEqual([{ step: 'ja', round: 8 }, { step: 'jb', round: 9 }])
    const d5 = report(dualNested, report(dualNested, d4.state, 'jb', 9).state, 'ja', 8)
    expect(d5.start).toEqual([{ step: 'join', round: 10 }])
    expect(report(dualNested, d5.state, 'join', 10).state.status).toEqual({ kind: 'done' })
  })

  it('tracks independent per-edge send_back budgets, branch switches, partial/dual arm rework, and inactive_back', () => {
    // Default send_back=3 allows 3 reworks and stops on the 4th; two labels have independent budgets.
    const selfRetry = workflow([
      {
        id: 'work', name: 'Work', prompt: 'P',
        branches: [
          { label: 'a', to: 'work' },
          { label: 'b', to: 'work', limit: 1 },
          { label: 'ok', end: 'done' },
        ],
      },
    ])
    let state = begin(selfRetry).state
    for (let i = 1; i <= 3; i++) {
      const next = report(selfRetry, state, 'work', i, 'a')
      expect(next.state.status).toEqual({ kind: 'running' })
      expect(next.start).toEqual([{ step: 'work', round: i + 1 }])
      state = next.state
    }
    const fourthA = report(selfRetry, state, 'work', 4, 'a')
    expect(fourthA.state.status).toEqual({ kind: 'limited', by: 'send_back', step: 'work', label: 'a' })

    // Label 'b' still has its own budget of 1 even after 'a' used 3.
    const firstB = report(selfRetry, state, 'work', 4, 'b')
    expect(firstB.state.status).toEqual({ kind: 'running' })
    expect(firstB.state.backs.get('work')?.get('a')).toBe(3)
    expect(firstB.state.backs.get('work')?.get('b')).toBe(1)
    const secondB = report(selfRetry, firstB.state, 'work', 5, 'b')
    expect(secondB.state.status).toEqual({ kind: 'limited', by: 'send_back', step: 'work', label: 'b' })

    // One-arm rework preserves independent sibling arm while forcing shared join to recompute;
    // two arms sending back together take the union of invalidated closures.
    const arms = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['l1', 'r1'] },
      { id: 'l1', name: 'L1', prompt: 'P', next: 'l2' },
      { id: 'r1', name: 'R1', prompt: 'P', next: 'r2' },
      {
        id: 'l2', name: 'L2', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'retry', to: 'l1' },
        ],
      },
      {
        id: 'r2', name: 'R2', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'retry', to: 'r1' },
        ],
      },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ], { parallel: 2 })
    const a1 = report(arms, begin(arms).state, 'fork', 1) // starts l1#2, r1#3
    const a2 = report(arms, report(arms, a1.state, 'l1', 2).state, 'r1', 3) // starts l2#4, r2#5

    // Only left arm retries; right arm result (r1, r2) is preserved.
    const oneArm = report(arms, report(arms, a2.state, 'l2', 4, 'retry').state, 'r2', 5, 'ok')
    expect(oneArm.start).toEqual([{ step: 'l1', round: 6 }])
    expect(oneArm.state.completed.has('r1')).toBe(true)
    expect(oneArm.state.completed.has('r2')).toBe(true)
    expect(oneArm.state.completed.has('l1')).toBe(false)
    expect(oneArm.state.completed.has('l2')).toBe(false)

    // Both arms retry in the same batch: both invalidated and both counters incremented.
    const bothArms = report(arms, report(arms, a2.state, 'l2', 4, 'retry').state, 'r2', 5, 'retry')
    expect(bothArms.start).toEqual([{ step: 'l1', round: 6 }, { step: 'r1', round: 7 }])
    expect(bothArms.state.completed.has('l1')).toBe(false)
    expect(bothArms.state.completed.has('r1')).toBe(false)
    expect(bothArms.state.backs.get('l2')?.get('retry')).toBe(1)
    expect(bothArms.state.backs.get('r2')?.get('retry')).toBe(1)

    // Rework that switches a branch choice + conditionally skipped back target => blocked/inactive_back.
    const skipBack = workflow([
      {
        id: 'gate', name: 'Gate', prompt: 'P',
        branches: [
          { label: 'fast', to: 'check' },
          { label: 'slow', to: 'prep' },
        ],
      },
      { id: 'prep', name: 'Prep', prompt: 'P', next: 'check' },
      {
        id: 'check', name: 'Check', prompt: 'P',
        branches: [
          { label: 'ok', end: 'done' },
          { label: 'redo-prep', to: 'prep' },
          { label: 'redo-gate', to: 'gate' },
        ],
      },
    ])
    const g0 = begin(skipBack)
    const fastCheck = report(skipBack, g0.state, 'gate', 1, 'fast')
    const blocked = report(skipBack, fastCheck.state, 'check', 2, 'redo-prep')
    expect(blocked.state.status).toEqual({ kind: 'blocked', by: 'inactive_back', step: 'check', target: 'prep' })
    expect(blocked.state.backs.size).toBe(0)

    // Going slow -> prep -> check -> redo-gate -> fast switches away from prep cleanly.
    const slow = report(skipBack, g0.state, 'gate', 1, 'slow')
    const checked = report(skipBack, slow.state, 'prep', 2)
    const backToGate = report(skipBack, checked.state, 'check', 3, 'redo-gate')
    expect(backToGate.start).toEqual([{ step: 'gate', round: 4 }])
    expect(backToGate.state.completed.has('prep')).toBe(false)
    const switchedFast = report(skipBack, backToGate.state, 'gate', 4, 'fast')
    expect(switchedFast.start).toEqual([{ step: 'check', round: 5 }])
    expect(report(skipBack, switchedFast.state, 'check', 5, 'ok').state.status).toEqual({ kind: 'done' })
  })

  it('validates all back routes atomically in a batch without partially committing sibling backs or results', () => {
    const arms = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['l1', 'r1'] },
      { id: 'l1', name: 'L1', prompt: 'P', next: 'l2' },
      { id: 'r1', name: 'R1', prompt: 'P', next: 'r2' },
      {
        id: 'l2', name: 'L2', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'retry', to: 'l1', limit: 1 },
        ],
      },
      {
        id: 'r2', name: 'R2', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'retry', to: 'r1', limit: 2 },
        ],
      },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ], { parallel: 2 })

    // Run once: fork#1 -> [l1#2, r1#3] -> [l2#4, r2#5] -> both retry (l2 uses 1/1, r2 uses 1/2).
    const s1 = report(arms, begin(arms).state, 'fork', 1)
    const s2 = report(arms, report(arms, s1.state, 'l1', 2).state, 'r1', 3)
    const s3 = report(arms, report(arms, s2.state, 'l2', 4, 'retry').state, 'r2', 5, 'retry')
    // Re-run both arms to reach [l2#8, r2#9] with backs: l2=1 (at limit), r2=1 (1 remaining).
    const s4 = report(arms, report(arms, s3.state, 'l1', 6).state, 'r1', 7)
    expect(s4.start).toEqual([{ step: 'l2', round: 8 }, { step: 'r2', round: 9 }])
    const beforeFail = s4.state

    // Both report retry in the same batch: l2 fails limit=1, so r2 must NOT increment to 2 and completed must not change.
    const failedLeft = report(arms, report(arms, beforeFail, 'l2', 8, 'retry').state, 'r2', 9, 'retry')
    expect(failedLeft.ok).toBe(true)
    expect(failedLeft.state.status).toEqual({ kind: 'limited', by: 'send_back', step: 'l2', label: 'retry' })
    expect(failedLeft.state.backs).toBe(beforeFail.backs)
    expect(failedLeft.state.backs.get('l2')?.get('retry')).toBe(1)
    expect(failedLeft.state.backs.get('r2')?.get('retry')).toBe(1)
    expect(failedLeft.state.completed).toBe(beforeFail.completed)
    expect(failedLeft.start).toEqual([])

    // Reverse case: earlier step (l2) is valid (0/2), later step (r2) is exhausted (1/1) -> neither commits.
    const reverseArms = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['l1', 'r1'] },
      { id: 'l1', name: 'L1', prompt: 'P', next: 'l2' },
      { id: 'r1', name: 'R1', prompt: 'P', next: 'r2' },
      {
        id: 'l2', name: 'L2', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'retry', to: 'l1', limit: 2 },
        ],
      },
      {
        id: 'r2', name: 'R2', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'retry', to: 'r1', limit: 1 },
        ],
      },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ], { parallel: 2 })

    const r1 = report(reverseArms, begin(reverseArms).state, 'fork', 1)
    const r2 = report(reverseArms, report(reverseArms, r1.state, 'l1', 2).state, 'r1', 3)
    const r3 = report(reverseArms, report(reverseArms, r2.state, 'l2', 4, 'retry').state, 'r2', 5, 'retry')
    const r4 = report(reverseArms, report(reverseArms, r3.state, 'l1', 6).state, 'r1', 7)
    const beforeRightFail = r4.state

    const failedRight = report(reverseArms, report(reverseArms, beforeRightFail, 'l2', 8, 'retry').state, 'r2', 9, 'retry')
    expect(failedRight.state.status).toEqual({ kind: 'limited', by: 'send_back', step: 'r2', label: 'retry' })
    expect(failedRight.state.backs).toBe(beforeRightFail.backs)
    expect(failedRight.state.backs.get('l2')?.get('retry')).toBe(1)
    expect(failedRight.state.backs.get('r2')?.get('retry')).toBe(1)
    expect(failedRight.state.completed).toBe(beforeRightFail.completed)
    expect(failedRight.start).toEqual([])
  })

  it('enforces settlement failure priority (dropped > inactive_back > send_back) and earliest declaration tie-breaking', () => {
    // Two parallel arms where each arm can skip its prep step (enabling inactive_back), exhaust send_back, or drop.
    const graph = workflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['lgate', 'rgate'] },
      {
        id: 'lgate', name: 'LGate', prompt: 'P',
        branches: [
          { label: 'fast', to: 'lcheck' },
          { label: 'slow', to: 'lprep' },
        ],
      },
      {
        id: 'rgate', name: 'RGate', prompt: 'P',
        branches: [
          { label: 'fast', to: 'rcheck' },
          { label: 'slow', to: 'rprep' },
        ],
      },
      { id: 'lprep', name: 'LPrep', prompt: 'P', next: 'lcheck' },
      { id: 'rprep', name: 'RPrep', prompt: 'P', next: 'rcheck' },
      {
        id: 'lcheck', name: 'LCheck', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'drop', end: 'dropped' },
          { label: 'retry-self', to: 'lcheck', limit: 1 },
          { label: 'redo-prep', to: 'lprep', limit: 1 },
        ],
      },
      {
        id: 'rcheck', name: 'RCheck', prompt: 'P',
        branches: [
          { label: 'ok', to: 'join' },
          { label: 'drop', end: 'dropped' },
          { label: 'retry-self', to: 'rcheck', limit: 1 },
          { label: 'redo-prep', to: 'rprep', limit: 1 },
        ],
      },
      { id: 'join', name: 'Join', prompt: 'P', next: 'done' },
    ], { parallel: 2 })

    // Reach [lcheck, rcheck] with both lprep and rprep skipped, and exhaust both self-retry limits (1/1 each).
    const s1 = report(graph, begin(graph).state, 'fork', 1) // [lgate#2, rgate#3]
    const s2 = report(graph, report(graph, s1.state, 'lgate', 2, 'fast').state, 'rgate', 3, 'fast') // [lcheck#4, rcheck#5]
    const s3 = report(graph, report(graph, s2.state, 'lcheck', 4, 'retry-self').state, 'rcheck', 5, 'retry-self') // [lcheck#6, rcheck#7]
    const readyAtLimit = s3.state
    expect(readyAtLimit.batch).toEqual([{ step: 'lcheck', round: 6 }, { step: 'rcheck', round: 7 }])
    expect(readyAtLimit.backs.get('lcheck')?.get('retry-self')).toBe(1)
    expect(readyAtLimit.backs.get('rcheck')?.get('retry-self')).toBe(1)

    // 1) inactive_back (rcheck, declared later) beats send_back limit (lcheck, declared earlier).
    const inactiveBeatsLimit = report(
      graph,
      report(graph, readyAtLimit, 'lcheck', 6, 'retry-self').state,
      'rcheck', 7, 'redo-prep',
    )
    expect(inactiveBeatsLimit.state.status).toEqual({
      kind: 'blocked', by: 'inactive_back', step: 'rcheck', target: 'rprep',
    })
    expect(inactiveBeatsLimit.state.backs).toBe(readyAtLimit.backs)

    // 2) Two send_back limits in the same batch pick the earliest declared step (lcheck), even if rcheck reports first.
    const bothLimited = report(
      graph,
      report(graph, readyAtLimit, 'rcheck', 7, 'retry-self').state,
      'lcheck', 6, 'retry-self',
    )
    expect(bothLimited.state.status).toEqual({
      kind: 'limited', by: 'send_back', step: 'lcheck', label: 'retry-self',
    })

    // 3) Two inactive_back failures in the same batch pick the earliest declared step (lcheck).
    const bothInactive = report(
      graph,
      report(graph, readyAtLimit, 'rcheck', 7, 'redo-prep').state,
      'lcheck', 6, 'redo-prep',
    )
    expect(bothInactive.state.status).toEqual({
      kind: 'blocked', by: 'inactive_back', step: 'lcheck', target: 'lprep',
    })

    // 4) dropped (rcheck) beats send_back limit (lcheck) and also beats inactive_back (lcheck).
    const dropBeatsLimit = report(
      graph,
      report(graph, readyAtLimit, 'lcheck', 6, 'retry-self').state,
      'rcheck', 7, 'drop',
    )
    expect(dropBeatsLimit.state.status).toEqual({ kind: 'dropped' })

    const dropBeatsInactive = report(
      graph,
      report(graph, readyAtLimit, 'lcheck', 6, 'redo-prep').state,
      'rcheck', 7, 'drop',
    )
    expect(dropBeatsInactive.state.status).toEqual({ kind: 'dropped' })
  })

  it('enforces max_rounds atomically per batch, prioritizes send_back over max_rounds, and cancels only unreported turns on abort', () => {
    // max_rounds=1: single-step succeeds, two-step fails.
    const one = workflow([{ id: 'a', name: 'A', prompt: 'P', next: 'done' }], { max_rounds: 1 })
    expect(report(one, begin(one).state, 'a', 1).state.status).toEqual({ kind: 'done' })

    const two = workflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'b' },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ], { max_rounds: 1 })
    const twoOver = report(two, begin(two).state, 'a', 1)
    expect(twoOver.state.status).toEqual({ kind: 'limited', by: 'max_rounds' })
    expect(twoOver.state.rounds).toBe(1)
    expect(twoOver.start).toEqual([])

    // 1 round remaining when next batch requires 2 steps => refuse whole batch, no half-batch.
    const fork = workflow([
      { id: 'a', name: 'A', prompt: 'P', next: ['b', 'c'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
      { id: 'c', name: 'C', prompt: 'P', next: 'done' },
    ], { max_rounds: 2, parallel: 2 })
    const halfRefused = report(fork, begin(fork).state, 'a', 1)
    expect(halfRefused.state.status).toEqual({ kind: 'limited', by: 'max_rounds' })
    expect(halfRefused.state.rounds).toBe(1)
    expect(halfRefused.start).toEqual([])

    // Send-back edge limit takes priority over max_rounds when both are reached together.
    const bothLimited = workflow([
      {
        id: 'a', name: 'A', prompt: 'P',
        branches: [
          { label: 'retry', to: 'a', limit: 1 },
          { label: 'ok', end: 'done' },
        ],
      },
    ], { max_rounds: 2 })
    const r1 = report(bothLimited, begin(bothLimited).state, 'a', 1, 'retry')
    expect(r1.state.rounds).toBe(2)
    const r2 = report(bothLimited, r1.state, 'a', 2, 'retry')
    expect(r2.state.status).toEqual({ kind: 'limited', by: 'send_back', step: 'a', label: 'retry' })

    // Abort after partial receipt cancels only unreported turns.
    const parallel = workflow([
      { id: 'a', name: 'A', prompt: 'P', next: ['b', 'c', 'd'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
      { id: 'c', name: 'C', prompt: 'P', next: 'done' },
      { id: 'd', name: 'D', prompt: 'P', next: 'done' },
    ], { parallel: 3 })
    const p1 = report(parallel, begin(parallel).state, 'a', 1)
    const pPartial = report(parallel, p1.state, 'c', 3)
    const aborted = advance(parallel, pPartial.state, { kind: 'abort' })
    expect(aborted.ok).toBe(true)
    expect(aborted.state.status).toEqual({ kind: 'aborted' })
    expect(aborted.state.batch).toEqual([])
    expect(aborted.state.received).toEqual([])
    expect(aborted.start).toEqual([])
    expect(aborted.cancel).toEqual([{ step: 'b', round: 2 }, { step: 'd', round: 4 }])
  })

  it('keeps prior state and nested Maps immutable and isolates interleaved runs', () => {
    const graph = parseWorkflowYaml(SECTION_3_YAML)
    const runA0 = begin(graph)
    const runB0 = begin(graph)

    const runA1 = report(graph, runA0.state, 'fix', 1)
    const runA2 = report(graph, report(graph, runA1.state, 'types', 2).state, 'unit', 3)
    const beforeRework = runA2.state
    const completedSnapshot = new Map(beforeRework.completed)
    const backsSnapshot = new Map([...beforeRework.backs].map(([k, v]) => [k, new Map(v)]))

    const reworked1 = report(graph, beforeRework, 'review', 4, '返工')
    const reworked2 = report(graph, beforeRework, 'review', 4, '返工')

    expect(reworked1).toEqual(reworked2)
    expect(beforeRework.completed).toEqual(completedSnapshot)
    expect(beforeRework.backs).toEqual(backsSnapshot)
    expect(reworked1.state.backs.get('review')?.get('返工')).toBe(1)

    // Interleaved run B is completely unaffected by run A.
    const runB1 = report(graph, runB0.state, 'fix', 1)
    expect(runB1.start).toEqual([{ step: 'types', round: 2 }, { step: 'unit', round: 3 }])
    expect(runB1.state.backs.size).toBe(0)
  })
})
