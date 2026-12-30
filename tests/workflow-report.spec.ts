/** Workflow wire-state serialization, `report_step` validation, per-step model selection/isolation, and tool permission guards. */
import { randomUUID } from 'node:crypto'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { z } from 'zod'
import { Context } from '@deepseek-ai/cordis'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import { agentEvents, installModelSelection, type Agent, type ModelSelection, type ModelSelectionRef } from '@deepseek-ai/dsh-agent'
import { ReasoningEffortId, ToolCallId } from '@deepseek-ai/dsh-llm'
import { Session, SessionId } from '@deepseek-ai/dsh-session'
import { createScope } from '@deepseek-ai/dsh-scope'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { Effects } from '../src/app/effects.ts'
import { Prompts } from '../src/app/prompts.ts'
import { initializeRoleModel } from '../src/app/role-models.ts'
import { Sessions } from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { workflowStepTools } from '../src/app/tools/executor.ts'
import { HealthBoard } from '../src/infra/health.ts'
import {
  ReportArgs,
  WorkflowCorruptError,
  compile,
  decode,
  deserializePlan,
  encode,
  loadWorkflowCatalog,
  serializePlan,
  validateActiveBatch,
  type Attempt,
  type BatchRecord,
  type Run,
} from '../src/executor/workflow/contracts.ts'
import { advance, begin } from '../src/workflow/router.ts'
import { parseWorkflowYaml } from '../src/workflow/schema.ts'
import { feishu, startRuntime, type Host } from './fixtures/host.ts'

const dirs: string[] = []
const hosts: Host[] = []
const contexts: Context[] = []
function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  dirs.push(dir)
  return dir
}
afterEach(async () => {
  while (hosts.length) await hosts.pop()!.stop()
  while (contexts.length) await contexts.pop()!.fiber.dispose()
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true })
  vi.restoreAllMocks()
})

const BRANCH_YAML = `format: 2
name: 中文分支流
description: 含中文标签与回退的串行工作流
limits:
  send_back: 2
  parallel: 3
steps:
  - id: build
    name: 实现
    mode: auto
    output: note
    prompt: 完成改动并汇报
    options:
      model_hint: coder
      permission: accept-edits
    next: review
  - id: review
    name: 审阅
    mode: review
    output: document
    prompt: 核对改动并输出 Markdown 结论
    options:
      review_of: [build]
      model_hint: reviewer
      permission: read-only
    branches:
      - label: 通过
        end: done
      - label: 返工
        to: build
        limit: 2
`

describe('workflow state serialization & catalog validation', () => {
  it('round-trips Chinese labels, nested backs, completed with/without labels, and produces identical next advance', () => {
    const graph = parseWorkflowYaml(BRANCH_YAML)
    let state = begin(graph).state
    // Round 1: build (no label)
    let tr = advance(graph, state, { kind: 'reported', report: { step: 'build', round: 1 } })
    expect(tr.ok).toBe(true)
    state = tr.state
    // Round 2: review -> 返工
    tr = advance(graph, state, { kind: 'reported', report: { step: 'review', round: 2, label: '返工' } })
    expect(tr.ok).toBe(true)
    state = tr.state
    // Round 3: build (no label) -> review#4
    tr = advance(graph, state, { kind: 'reported', report: { step: 'build', round: 3 } })
    expect(tr.ok).toBe(true)
    state = tr.state

    const wire = JSON.parse(JSON.stringify(encode(state))) as unknown
    const restored = decode(wire, graph)
    expect(restored.rounds).toBe(4)
    expect(restored.batch).toEqual([{ step: 'review', round: 4 }])
    expect([...restored.completed.entries()]).toEqual([['build', { step: 'build', round: 3 }]])
    expect(restored.backs.get('review')?.get('返工')).toBe(1)

    // Next advance on restored state matches original state identically.
    const nextOriginal = advance(graph, state, { kind: 'reported', report: { step: 'review', round: 4, label: '通过' } })
    const nextRestored = advance(graph, restored, { kind: 'reported', report: { step: 'review', round: 4, label: '通过' } })
    expect(encode(nextRestored.state)).toEqual(encode(nextOriginal.state))
  })

  it('rejects corrupt wire states: duplicate keys, unknown nodes, out-of-bounds rounds, invalid labels, and batch mismatches', () => {
    const graph = parseWorkflowYaml(BRANCH_YAML)
    const valid = {
      status: { kind: 'running' },
      rounds: 2,
      batch: [{ step: 'review', round: 2 }],
      received: [],
      completed: [{ step: 'build', round: 1 }],
      backs: [],
    }
    expect(decode(valid, graph).rounds).toBe(2)

    // Duplicate completed key
    expect(() => decode({ ...valid, rounds: 3, batch: [{ step: 'review', round: 3 }], completed: [{ step: 'build', round: 1 }, { step: 'build', round: 2 }] }, graph))
      .toThrow(WorkflowCorruptError)
    // Duplicate backs outer key
    expect(() => decode({ ...valid, backs: [['review', [['返工', 1]]], ['review', [['返工', 1]]]] }, graph))
      .toThrow(WorkflowCorruptError)
    // Duplicate backs inner label
    expect(() => decode({ ...valid, backs: [['review', [['返工', 1], ['返工', 1]]]] }, graph))
      .toThrow(WorkflowCorruptError)
    // Unknown node
    expect(() => decode({ ...valid, batch: [{ step: 'ghost', round: 2 }] }, graph))
      .toThrow(WorkflowCorruptError)
    // Out-of-bounds round
    expect(() => decode({ ...valid, batch: [{ step: 'review', round: 9 }] }, graph))
      .toThrow(WorkflowCorruptError)
    // Running without unique batch
    expect(() => decode({ ...valid, batch: [] }, graph))
      .toThrow(WorkflowCorruptError)
    // Terminal with active batch
    expect(() => decode({ ...valid, status: { kind: 'done' }, batch: [{ step: 'review', round: 2 }] }, graph))
      .toThrow(WorkflowCorruptError)
    // Invalid label on completed step
    expect(() => decode({ ...valid, completed: [{ step: 'build', round: 1, label: 'Done' }] }, graph))
      .toThrow(WorkflowCorruptError)
    // Non-empty received
    expect(() => decode({ ...valid, received: [{ step: 'review', round: 2 }] }, graph))
      .toThrow(WorkflowCorruptError)
  })

  it('serializes Plan via Definition (not Graph), enables Phase 3 parallel & editable allowed_paths, and still rejects collab/attachments/duplicates', () => {
    const plan = compile({
      id: 'wf-branch',
      source: 'feishu',
      cap: 'accept-edits',
      candidates: [
        { agent: 'dsh', route: { provider: 'p', model: 'm1' }, hints: ['coder'] },
        { agent: 'dsh', route: { provider: 'p', model: 'm2' }, hints: ['reviewer'] },
      ],
      yaml: BRANCH_YAML,
    })
    const raw = JSON.parse(serializePlan(plan)) as Record<string, unknown>
    expect(raw.definition).toMatchObject({ format: 2, name: '中文分支流' })
    const rehydrated = deserializePlan(raw)
    expect(rehydrated.definition.entry).toBe('build')

    // Phase 3 accepts parallel next / branches[].to and editable allowed_paths on load and snapshot restore.
    const goodCases: [string, unknown][] = [
      ['parallel next & branches', [{
        id: 'par', source: 'feishu', cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: 'format: 2\nname: P\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    branches:\n      - label: ok\n        end: done\n      - label: fan\n        to: [b, c]\n  - id: b\n    name: B\n    prompt: P\n    options: { permission: accept-edits, allowed_paths: ["src/**"] }\n    next: done\n  - id: c\n    name: C\n    prompt: P\n    next: done\n',
      }]],
      ['editable allowed_paths', [{
        id: 'ap', source: 'feishu', cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: 'format: 2\nname: AP\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    options: { permission: accept-edits, allowed_paths: ["src/**"] }\n    next: done\n',
      }]],
    ]
    for (const [label, payload] of goodCases) {
      const dir = tempDir('wf-good-catalog-')
      writeFileSync(join(dir, 'workflows.json'), JSON.stringify(payload))
      const loaded = loadWorkflowCatalog(dir)
      expect(loaded.size, label).toBe(1)
      const first = [...loaded.values()][0]!
      expect(deserializePlan(JSON.parse(serializePlan(first))).id).toBe(first.id)
    }

    // Still reject collab mode, allow_attachments, invalid allowed_paths, duplicate id/source.
    const badCases: [string, unknown][] = [
      ['collab mode', [{
        id: 'col', source: 'feishu', cap: 'read-only',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: 'format: 2\nname: C\ndescription: D\nsteps:\n  - id: a\n    name: A\n    mode: collab\n    prompt: P\n    next: done\n',
      }]],
      ['allow_attachments', [{
        id: 'att', source: 'feishu', cap: 'read-only',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: 'format: 2\nname: A\ndescription: D\nsteps:\n  - id: a\n    name: A\n    mode: input\n    input: { allow_attachments: true }\n    prompt: P\n    next: done\n',
      }]],
      ['invalid allowed_paths', [{
        id: 'bad-path', source: 'feishu', cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: 'format: 2\nname: BP\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    options: { permission: accept-edits, allowed_paths: ["../escape"] }\n    next: done\n',
      }]],
      ['duplicate source', [
        { id: 'w1', source: 'feishu', cap: 'read-only', candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }], yaml: 'format: 2\nname: W1\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    next: done\n' },
        { id: 'w2', source: 'feishu', cap: 'read-only', candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }], yaml: 'format: 2\nname: W2\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    next: done\n' },
      ]],
      ['duplicate id', [
        { id: 'same', source: 'feishu', cap: 'read-only', candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }], yaml: 'format: 2\nname: W1\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    next: done\n' },
        { id: 'same', source: 'github', cap: 'read-only', candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }], yaml: 'format: 2\nname: W2\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    next: done\n' },
      ]],
    ]
    for (const [label, payload] of badCases) {
      const dir = tempDir('wf-bad-catalog-')
      writeFileSync(join(dir, 'workflows.json'), JSON.stringify(payload))
      expect(() => loadWorkflowCatalog(dir), label).toThrow()
    }
    // Missing workflows.json returns an empty catalog.
    expect(loadWorkflowCatalog(tempDir('wf-missing-')).size).toBe(0)
  })

  it('round-trips parallel partial received wire state and rejects out-of-order, full, duplicate, or over-parallel states', () => {
    const parallelGraph = parseWorkflowYaml(`format: 2
name: Parallel
description: Fan-out codec test
limits:
  parallel: 2
steps:
  - id: start
    name: Start
    prompt: Start
    next: [a, b]
  - id: a
    name: A
    prompt: A
    next: join
  - id: b
    name: B
    prompt: B
    next: join
  - id: join
    name: Join
    prompt: Join
    next: done
`)
    let s = begin(parallelGraph).state
    s = advance(parallelGraph, s, { kind: 'reported', report: { step: 'start', round: 1 } }).state
    expect(s.batch).toEqual([{ step: 'a', round: 2 }, { step: 'b', round: 3 }])
    // Partial report: b finishes first; router keeps received ordered by batch.
    const partial = advance(parallelGraph, s, { kind: 'reported', report: { step: 'b', round: 3 } }).state
    const wire = JSON.parse(JSON.stringify(encode(partial))) as Record<string, unknown>
    const restored = decode(wire, parallelGraph)
    expect(restored.received).toEqual([{ step: 'b', round: 3 }])
    // Advancing restored state with a#2 matches uninterrupted advance identically.
    const directNext = advance(parallelGraph, partial, { kind: 'reported', report: { step: 'a', round: 2 } })
    const restoredNext = advance(parallelGraph, restored, { kind: 'reported', report: { step: 'a', round: 2 } })
    expect(encode(restoredNext.state)).toEqual(encode(directNext.state))

    // Reject full received (equal to batch length).
    expect(() => decode({ ...wire, received: [{ step: 'a', round: 2 }, { step: 'b', round: 3 }] }, parallelGraph)).toThrow(WorkflowCorruptError)
    // Reject out-of-declaration-order batch.
    expect(() => decode({ ...wire, batch: [{ step: 'b', round: 2 }, { step: 'a', round: 3 }], received: [] }, parallelGraph)).toThrow(WorkflowCorruptError)
    // Reject non-consecutive rounds.
    expect(() => decode({ ...wire, rounds: 4, batch: [{ step: 'a', round: 2 }, { step: 'b', round: 4 }], received: [] }, parallelGraph)).toThrow(WorkflowCorruptError)
    // Reject received referencing non-batch turn.
    expect(() => decode({ ...wire, received: [{ step: 'join', round: 4 }] }, parallelGraph)).toThrow(WorkflowCorruptError)
    // Reject exceeding limits.parallel (parallel=2, batch=3).
    expect(() => decode({
      status: { kind: 'running' },
      rounds: 3,
      batch: [{ step: 'start', round: 1 }, { step: 'a', round: 2 }, { step: 'b', round: 3 }],
      received: [],
      completed: [],
      backs: [],
    }, parallelGraph)).toThrow(WorkflowCorruptError)
  })

  it('rejects completed references pointing to unrouted or mismatched workflow_steps rows', () => {
    const dir = tempDir('wf-store-check-')
    const store = new Store(join(dir, 'db.sqlite'))
    const plan = compile({
      id: 'wf', source: 'feishu', cap: 'read-only',
      candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
      yaml: 'format: 2\nname: W\ndescription: D\nsteps:\n  - id: a\n    name: A\n    prompt: P\n    next: b\n  - id: b\n    name: B\n    prompt: P\n    next: done\n',
    })
    store.workflows.bind('t1', plan)
    const state = advance(plan.definition, begin(plan.definition).state, { kind: 'reported', report: { step: 'a', round: 1 } }).state
    store.workflows.insert({
      ticketId: 't1', assignmentId: 'a1', plan, revision: 0, phase: 'queued', state, startedAt: 1000, deadline: null, error: null,
    })
    // Missing workflow_steps row for completed step a#1 -> WorkflowCorruptError.
    expect(() => store.workflows.get('a1')).toThrow(WorkflowCorruptError)
    // Unrouted row (routed=false) -> still WorkflowCorruptError.
    store.workflows.put({ assignmentId: 'a1', step: 'a', round: 1, binding: null, output: { note: 'ok' }, decision: null, review: 'none', routed: false, updatedAt: 1000 })
    expect(() => store.workflows.get('a1')).toThrow(WorkflowCorruptError)
    // Routed row -> valid.
    store.workflows.put({ assignmentId: 'a1', step: 'a', round: 1, binding: null, output: { note: 'ok' }, decision: null, review: 'none', routed: true, updatedAt: 1000 })
    expect(store.workflows.get('a1')?.phase).toBe('queued')
    store.close()
  })
})

describe('report_step validation, model selection, and permission guards', () => {
  it('converts ReportArgs to valid JSON Schema', () => {
    const schema = z.toJSONSchema(ReportArgs) as Record<string, unknown>
    expect(schema).toMatchObject({
      type: 'object',
      additionalProperties: false,
      properties: {
        outcome: { type: 'string' },
        note: { type: 'string' },
        document: { type: 'string' },
      },
    })
  })

  it('validates report_step arguments, refuses invalid payloads without consuming submission, and seals tools after acceptance', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'branch-wf',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [
          { agent: 'dsh', route: { provider: 'p1', model: 'coder-model' }, hints: ['coder'] },
          { agent: 'dsh', route: { provider: 'p2', model: 'reviewer-model' }, hints: ['reviewer'] },
        ],
        yaml: BRANCH_YAML,
      }],
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep', 'bash', 'pwsh', 'skill', 'subagent'],
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 请实现并审阅'))
    const view1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect(view1.status).toBe(200)
    const step1Session = (view1.body.current as { session_id: string }).session_id
    expect(step1Session).toMatch(/^wf-/)
    expect(h.permissionPresets.set).not.toHaveBeenCalledWith(h.agents.get(step1Session)?.session, 'danger-full-access')

    // Check narrow business tools: only orchestrator_read and report_step (never orchestrator_report/ack/handback).
    expect([...h.tools.get(step1Session)!.keys()].sort()).toEqual(['orchestrator_read', 'report_step'])
    // Check restrict & guard on editable step 1: write/edit allowed, bash/skill/subagent denied.
    expect(h.restrictions.get(step1Session)?.at(-1)?.allow).toEqual(['read', 'read_image', 'glob', 'grep', 'write', 'edit'])
    expect(h.checkGuard(step1Session, 'write')).toBeUndefined()
    expect(h.checkGuard(step1Session, 'edit')).toBeUndefined()
    expect(h.checkGuard(step1Session, 'bash')).toMatch(/not allowed/)
    expect(h.checkGuard(step1Session, 'skill')).toMatch(/not allowed/)
    expect(h.checkGuard(step1Session, 'subagent')).toMatch(/not allowed/)

    const revBefore = Number(view1.body.revision)
    // 1. Extra/forged identity fields rejected by strict Zod schema.
    await expect(h.runTool(step1Session, 'report_step', { note: 'ok', ticketId: 'other', round: 99 })).rejects.toThrow()
    // 2. Blank note rejected by schema.
    await expect(h.runTool(step1Session, 'report_step', { note: '   ' })).rejects.toThrow()
    // 3. `next` step passing `outcome` refused with actionable reason, revision unchanged.
    expect(await h.runTool(step1Session, 'report_step', { outcome: 'Done', note: 'finished' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('omit "outcome"') })
    // 4. `output: note` passing `document` refused.
    expect(await h.runTool(step1Session, 'report_step', { document: '# body' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('forbids "document"') })
    // 5. Missing `note` refused.
    expect(await h.runTool(step1Session, 'report_step', {}))
      .toEqual({ accepted: false, reason: expect.stringContaining('requires a non-empty "note"') })
    // 6. Aborted signal refused without mutating state.
    const aborted = new AbortController()
    aborted.abort()
    expect(await h.runTool(step1Session, 'report_step', { note: 'done' }, aborted.signal))
      .toEqual({ accepted: false, reason: expect.stringContaining('aborted') })
    expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.revision).toBe(revBefore)

    // 7. Valid report succeeds!
    expect(await h.runTool(step1Session, 'report_step', { note: '实现完成，已验证。' })).toEqual({ accepted: true })
    // Immediately after submission, write/edit/read tools are sealed by the guard, and duplicate report_step is refused!
    expect(h.checkGuard(step1Session, 'write')).toMatch(/no longer executing|already been submitted/)
    expect(h.checkGuard(step1Session, 'read')).toMatch(/no longer executing|already been submitted/)
    expect(await h.runTool(step1Session, 'report_step', { note: 'second try' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('phase "submitted"') })

    // Late error on submitted session must NOT overwrite result.
    h.ctx.emit('agent/error', { agent: h.agents.get(step1Session), error: new Error('late network glitch') } as never)
    h.idleAgent(step1Session)
    await vi.waitFor(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect((v.body.current as { step: string } | null)?.step).toBe('review')
      expect(v.body.phase).toBe('executing')
    })

    // Step 2 (review): independent model selected, read-only permissions enforced!
    const view2 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const step2Session = (view2.body.current as { session_id: string }).session_id
    expect(step2Session).not.toBe(step1Session)
    expect(h.sessionEvents.get(step1Session)?.find(e => e.type === 'model/selection')?.data)
      .toEqual({ provider: 'p1', model: 'coder-model' })
    expect(h.sessionEvents.get(step2Session)?.find(e => e.type === 'model/selection')?.data)
      .toEqual({ provider: 'p2', model: 'reviewer-model' })
    expect(h.restrictions.get(step2Session)?.at(-1)?.allow).toEqual(['read', 'read_image', 'glob', 'grep'])
    expect(h.checkGuard(step2Session, 'read')).toBeUndefined()
    expect(h.checkGuard(step2Session, 'write')).toMatch(/not allowed/)
    expect(h.checkGuard(step2Session, 'edit')).toMatch(/not allowed/)

    // Stale report from step 1 session cannot touch step 2.
    expect(await h.runTool(step1Session, 'report_step', { note: 'late from step 1' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('Stale step report') })

    // Step 2 branching & document validation: missing outcome, wrong label, missing document.
    expect(await h.runTool(step2Session, 'report_step', { document: '# Review' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('requires "outcome"') })
    expect(await h.runTool(step2Session, 'report_step', { outcome: 'pass', document: '# Review' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('"通过", "返工"') })
    expect(await h.runTool(step2Session, 'report_step', { outcome: '通过', note: 'summary only' }))
      .toEqual({ accepted: false, reason: expect.stringContaining('Markdown "document"') })
    // Valid document + optional note accepted!
    expect(await h.runTool(step2Session, 'report_step', { outcome: '通过', document: '# 审阅通过\n逻辑清晰。', note: '摘要' }))
      .toEqual({ accepted: true })
  })

  it('catches canonical model aliases under review_of and blocks instead of falling back to global default', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'alias-wf',
        source: 'feishu',
        cap: 'read-only',
        candidates: [
          { agent: 'dsh', route: { provider: 'alias-a', model: 'fast' }, hints: ['coder'] },
          { agent: 'dsh', route: { provider: 'alias-b', model: 'smart' }, hints: ['reviewer'] },
        ],
        yaml: BRANCH_YAML,
      }],
      // Both configured aliases resolve to the SAME canonical provider/model!
      resolveModel: async () => ({ provider: 'canonical', model: 'same-model' }),
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 测试别名隔离'))
    const v1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const s1 = (v1.body.current as { session_id: string }).session_id
    expect(await h.runTool(s1, 'report_step', { note: 'build done' })).toEqual({ accepted: true })
    h.idleAgent(s1)

    await vi.waitFor(async () => {
      const v2 = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v2.body.phase).toBe('blocked')
      expect(String(v2.body.error)).toContain('no independent model candidate')
    })
    expect(h.runtime.store.tickets.get(ticket.id)!.assignments.at(-1)?.report?.state).toBe('blocked')
  })

  it('preserves existing session selection on reload and blocks manual model switch away from bound identity', async () => {
    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(SystemPrompt)
    ctx.reflect.provide('llm', { resolveCallConfig: vi.fn(async value => value) })
    ctx.reflect.provide('sessionPersistence', { flush: vi.fn(async () => {}) })

    const session = Session.create(SessionId('wf-test-enforce'))
    const agent = { ctx, session } as Agent
    const host: ModelSelectionRef = {
      get current() { return session.requestHeader()?.config ?? { provider: 'host', model: 'default' } },
      assembled: undefined,
    }
    installModelSelection(ctx, host)
    const request = () => agentEvents(ctx, agent).waterfall(
      'agent/request',
      { turn: 1, step: 1, signal: new AbortController().signal },
      async () => ({ provider: 'seed', model: 'seed' }),
    )

    const bound: ModelSelection = { provider: 'p1', model: 'm1', reasoningEffort: ReasoningEffortId('high') }
    await initializeRoleModel(ctx, agent, bound, { resolved: bound, enforceIdentity: true })
    await ctx.systemPrompt.assemble()
    expect(await request()).toEqual(bound)

    // Reload with matching selection succeeds without appending a duplicate selection event or duplicating request hooks.
    const countBefore = session.snapshotEvents().filter(e => e.type === 'model/selection').length
    const onSpy = vi.spyOn(ctx, 'on')
    await initializeRoleModel(ctx, agent, bound, { resolved: bound, enforceIdentity: true })
    await initializeRoleModel(ctx, agent, bound, { resolved: bound, enforceIdentity: true })
    expect(session.snapshotEvents().filter(e => e.type === 'model/selection').length).toBe(countBefore)
    expect(onSpy.mock.calls.filter(([name]) => name === 'agent/request')).toHaveLength(0)
    onSpy.mockRestore()

    // Manual switch away from bound identity: never overwritten, and blocks both reload and next request!
    const manual: ModelSelection = { provider: 'other', model: 'm2' }
    Object.defineProperty(host, 'current', { value: manual, configurable: true })
    const ev = session.append('model/selection', manual)
    ctx.emit('session/event', session, ev)
    await expect(initializeRoleModel(ctx, agent, bound, { resolved: bound, enforceIdentity: true }))
      .rejects.toThrow(/Workflow step model mismatch.*re-select/)
    await ctx.systemPrompt.assemble()
    await expect(request()).rejects.toThrow(/Workflow step model mismatch/)
    // The manual selection was NOT overwritten.
    expect(session.snapshotEvents().filter(e => e.type === 'model/selection').at(-1)?.data).toEqual(manual)
  })

  it('enforces real @deepseek-ai/dsh-tools restrict + guard for accept-edits, read-only, and post-submit sealing without danger-full-access', async () => {
    const dir = tempDir('wf-real-tools-')
    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)

    const ran: string[] = []
    for (const name of ['read', 'write', 'edit', 'read_image', 'glob', 'grep', 'bash', 'skill', 'subagent']) {
      ctx.tools.register({
        name,
        description: `Global ${name}`,
        parameters: { type: 'object', properties: {} },
        output: { schema: { type: 'object', additionalProperties: true }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
        execute: async () => { ran.push(name); return { ok: true, tool: name } },
      })
    }

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const board = new HealthBoard()
    const effects = new Effects(store, board)
    const prompts = new Prompts(store, () => 100_000, () => undefined, () => false)
    const agents = new Map<string, Agent>()
    const permissionSet = vi.fn()
    const persistence = { flush: vi.fn(async () => {}), open: vi.fn(async () => ({ read: async () => ({ events: [] }), [Symbol.asyncDispose]: async () => {} })) }

    ctx.reflect.provide('agents', agents)
    ctx.reflect.provide('llm', { resolveCallConfig: vi.fn(async (v: unknown) => v) })
    ctx.reflect.provide('sessionPersistence', persistence)
    ctx.reflect.provide('permissionPresets', {
      current: () => 'workspace-write',
      resolve: (name: string) => ({ sandbox: name, approval: 'never' }),
      set: permissionSet,
    })
    ctx.reflect.provide('workspaceRegistry', { create: async (cwd: string) => ({ id: cwd }) })
    const scopedParent = await new Promise<Context>(resolve => { ctx.inject(['systemPrompt', 'tools'], child => { resolve(child) }) })
    ctx.reflect.provide('sessionController', {
      create: vi.fn(async ({ sessionId }: { sessionId: string }) => {
        const session = Session.create(SessionId(sessionId))
        const agent = { id: session.id, session, status: 'running' as const } as unknown as Agent
        Object.assign(agent, { ctx: createScope(scopedParent, agent).ctx })
        agents.set(sessionId, agent)
      }),
      resolveAgent: vi.fn(async (id: string) => agents.has(id) ? { agent: agents.get(id) } : { error: { code: 'session/not-found' } }),
      rename: vi.fn(async () => {}),
    })

    const plan = compile({
      id: 'real-tools-wf',
      source: 'feishu',
      cap: 'accept-edits',
      candidates: [
        { agent: 'dsh', route: { provider: 'p1', model: 'coder' }, hints: ['coder'] },
        { agent: 'dsh', route: { provider: 'p2', model: 'reviewer' }, hints: ['reviewer'] },
      ],
      yaml: BRANCH_YAML,
    })
    store.tickets.save({
      id: 't-real', title: 'Real Tools', decisionId: 'd1', channels: [], undelivered: [], inputs: [],
      createdAt: '2026-09-09T00:00:00.000Z', updatedAt: '2026-09-09T00:00:00.000Z',
      mandate: { strength: 'explicit', policyVersion: 'v1', basis: { via: 'listed' }, actor: { source: 'feishu', id: 'u1' }, scope: 'all' },
      origin: { triggerId: 'tr1', triggerIds: ['tr1'] },
      assignments: [{ id: 'a-real', state: 'running', createdAt: '2026-09-09T00:00:00.000Z', startedAt: '2026-09-09T00:00:00.000Z' }],
    })
    store.workflows.bind('t-real', plan)
    const state1 = begin(plan.definition).state
    store.workflows.insert({
      ticketId: 't-real', assignmentId: 'a-real', plan, revision: 0, phase: 'executing', state: state1, startedAt: 1000, deadline: null, error: null,
    })

    const editBinding = {
      ticketId: 't-real', assignmentId: 'a-real', step: 'build', round: 1, sessionId: 'wf-real-edit',
      identity: { agent: 'dsh' as const, route: { provider: 'p1', model: 'coder' } }, permission: 'accept-edits' as const,
    }
    store.workflows.put({
      assignmentId: 'a-real', step: 'build', round: 1, binding: editBinding, output: null, decision: null, review: 'none', routed: false, updatedAt: 1000,
    })

    const sessions = new Sessions({
      context: ctx, store, prompts, effects, health: board.claim('models'), masterId: 'master-1',
      lifetime: new AbortController().signal, closing: () => false, environment: () => [],
      tools: () => [],
      workflowTools: (_agent, _ticket, binding) => workflowStepTools({
        resources: {} as never,
        workflow: {
          report: () => {
            const current = store.workflows.get('a-real')!
            store.workflows.put({ ...store.workflows.attempt('a-real', 1)!, output: { note: 'done' }, updatedAt: 2000 })
            store.workflows.save({ ...current, phase: 'submitted' }, current.revision)
            return { accepted: true }
          },
        },
      }, binding),
    })

    try {
      const editAgent = await sessions.ensure(editBinding.sessionId, dir, 'Build', 'worker', { binding: editBinding })
      // Workflow steps must never escalate to danger-full-access.
      expect(permissionSet).not.toHaveBeenCalled()

      // Real ToolRuntime execution on accept-edits step: read/write/edit succeed without approval, bash/skill/subagent denied!
      let seq = 0
      const exec = (agent: Agent, name: string, args: Record<string, unknown> = {}) =>
        agent.ctx.tools.execute({ callId: ToolCallId(`call-${++seq}`), name, arguments: args, agent, signal: new AbortController().signal })

      expect((await exec(editAgent, 'read')).isError).toBe(false)
      expect((await exec(editAgent, 'write')).isError).toBe(false)
      expect((await exec(editAgent, 'edit')).isError).toBe(false)
      expect((await exec(editAgent, 'bash')).isError).toBe(true)
      expect((await exec(editAgent, 'skill')).isError).toBe(true)
      expect((await exec(editAgent, 'subagent')).isError).toBe(true)
      expect(ran).toEqual(['read', 'write', 'edit'])

      // Submitting report_step succeeds and IMMEDIATELY seals write/edit/read on real ToolRuntime!
      expect((await exec(editAgent, 'report_step', { note: 'done' })).isError).toBe(false)
      const afterWrite = await exec(editAgent, 'write')
      const afterRead = await exec(editAgent, 'read')
      expect(afterWrite.isError).toBe(true)
      expect(afterRead.isError).toBe(true)
      expect(ran).toEqual(['read', 'write', 'edit'])

      // Round 2 (read-only review step): read/glob/grep succeed; write/edit/bash denied on real ToolRuntime!
      const state2 = advance(plan.definition, state1, { kind: 'reported', report: { step: 'build', round: 1 } }).state
      store.workflows.put({ ...store.workflows.attempt('a-real', 1)!, routed: true, updatedAt: 2100 })
      const cur = store.workflows.get('a-real')!
      store.workflows.save({ ...cur, phase: 'executing', state: state2 }, cur.revision)
      const roBinding = {
        ticketId: 't-real', assignmentId: 'a-real', step: 'review', round: 2, sessionId: 'wf-real-ro',
        identity: { agent: 'dsh' as const, route: { provider: 'p2', model: 'reviewer' } }, permission: 'read-only' as const,
      }
      store.workflows.put({
        assignmentId: 'a-real', step: 'review', round: 2, binding: roBinding, output: null, decision: null, review: 'none', routed: false, updatedAt: 2200,
      })
      const roAgent = await sessions.ensure(roBinding.sessionId, dir, 'Review', 'worker', { binding: roBinding })
      expect((await exec(roAgent, 'read')).isError).toBe(false)
      expect((await exec(roAgent, 'glob')).isError).toBe(false)
      expect((await exec(roAgent, 'write')).isError).toBe(true)
      expect((await exec(roAgent, 'edit')).isError).toBe(true)
      expect((await exec(roAgent, 'bash')).isError).toBe(true)
    } finally {
      sessions.dispose()
      store.close()
    }
  })

  it('rejects unknown wf-* before sessionController.create and fails closed when permissionPresets lacks current()', async () => {
    const dir = tempDir('wf-m8-guard-')
    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const board = new HealthBoard()
    const effects = new Effects(store, board)
    const prompts = new Prompts(store, () => 100_000, () => undefined, () => false)
    const agents = new Map<string, Agent>()
    const createSpy = vi.fn(async ({ sessionId, workspaceId }: { sessionId: string; workspaceId: string }) => {
      const rawSession = Session.create(SessionId(sessionId))
      const session = Object.assign(Object.create(Object.getPrototypeOf(rawSession)), rawSession, {
        header: { ...rawSession.header, cwd: workspaceId },
      })
      const agent = { id: rawSession.id, session, status: 'running' as const } as unknown as Agent
      Object.assign(agent, { ctx: createScope(scopedParent, agent).ctx })
      agents.set(sessionId, agent)
    })
    ctx.reflect.provide('agents', agents)
    ctx.reflect.provide('llm', { resolveCallConfig: vi.fn(async (v: unknown) => v) })
    ctx.reflect.provide('sessionPersistence', { flush: vi.fn(async () => {}), open: vi.fn(async () => ({ read: async () => ({ events: [] }), [Symbol.asyncDispose]: async () => {} })) })
    // permissionPresets service exists WITHOUT `current()` -> must fail closed ('unknown') for accept-edits!
    ctx.reflect.provide('permissionPresets', { set: vi.fn() })
    ctx.reflect.provide('workspaceRegistry', { create: async (cwd: string) => ({ id: cwd }) })
    const scopedParent = await new Promise<Context>(resolve => { ctx.inject(['systemPrompt', 'tools'], child => { resolve(child) }) })
    ctx.reflect.provide('sessionController', {
      create: createSpy,
      resolveAgent: vi.fn(async (id: string) => agents.has(id) ? { agent: agents.get(id) } : { error: { code: 'session/not-found' } }),
      rename: vi.fn(async () => {}),
    })

    const sessions = new Sessions({
      context: ctx, store, prompts, effects, health: board.claim('models'), masterId: 'master-1',
      lifetime: new AbortController().signal, closing: () => false, environment: () => [],
      tools: () => [],
    })

    try {
      // Unknown wf-* MUST reject BEFORE sessionController.create is ever called (no orphan session).
      await expect(sessions.ensure('wf-unknown-orphan', dir, 'Unknown', 'worker')).rejects.toThrow(/Unknown workflow session/)
      expect(createSpy).not.toHaveBeenCalled()

      // Known accept-edits binding under permissionPresets without current() -> ensure() throws before prompt!
      const plan = compile({
        id: 'fail-closed-wf',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p1', model: 'm1' }, hints: [] }],
        yaml: BRANCH_YAML,
      })
      store.tickets.save({
        id: 't-fc', title: 'FC', decisionId: 'd1', channels: [], undelivered: [], inputs: [],
        createdAt: '2026-09-09T00:00:00.000Z', updatedAt: '2026-09-09T00:00:00.000Z',
        mandate: { strength: 'explicit', policyVersion: 'v1', basis: { via: 'listed' }, actor: { source: 'feishu', id: 'u1' }, scope: 'all' },
        origin: { triggerId: 'tr1', triggerIds: ['tr1'] },
        assignments: [{ id: 'a-fc', state: 'running', createdAt: '2026-09-09T00:00:00.000Z', startedAt: '2026-09-09T00:00:00.000Z' }],
      })
      store.workflows.bind('t-fc', plan)
      const st = begin(plan.definition).state
      store.workflows.insert({
        ticketId: 't-fc', assignmentId: 'a-fc', plan, revision: 0, phase: 'executing', state: st, startedAt: 1000, deadline: null, error: null,
      })
      const binding = {
        ticketId: 't-fc', assignmentId: 'a-fc', step: 'build', round: 1, sessionId: 'wf-fc-1',
        identity: { agent: 'dsh' as const, route: { provider: 'p1', model: 'm1' } }, permission: 'accept-edits' as const,
      }
      store.workflows.put({
        assignmentId: 'a-fc', step: 'build', round: 1, binding, output: null, decision: null, review: 'none', routed: false, updatedAt: 1000,
      })
      await expect(sessions.ensure(binding.sessionId, dir, 'Build', 'worker', { binding }))
        .rejects.toThrow(/session sandbox permissions could not be confirmed narrow/)
    } finally {
      sessions.dispose()
      store.close()
    }
  })

  it('enforces validateActiveBatch invariants and rejects live multi-turn/managed runs missing an active batch row (M9)', () => {
    const dir = tempDir('wf-m9-validate-')
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    try {
      const parallelYaml = `format: 2
name: 校验流
description: 跨表与批次不变量测试
limits:
  parallel: 3
steps:
  - id: entry
    name: 入口
    mode: input
    output: note
    prompt: 入口
    next: [w1, w2, ask]
  - id: w1
    name: 写1
    mode: auto
    output: note
    prompt: 写1
    options: { permission: accept-edits, allowed_paths: ["src/a/**"] }
    next: done
  - id: w2
    name: 写2
    mode: auto
    output: note
    prompt: 写2
    options: { permission: accept-edits, allowed_paths: ["src/b/**"] }
    next: done
  - id: ask
    name: 人工
    mode: input
    output: note
    prompt: 人工
    next: done
`
      const plan = compile({
        id: 'validate-wf',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: parallelYaml,
      })
      const s0 = begin(plan.definition).state
      const s1 = advance(plan.definition, s0, { kind: 'reported', report: { step: 'entry', round: 1 } })
      expect(s1.ok).toBe(true)
      const batchState = s1.ok ? s1.state : s0

      const baseRun: Run = {
        ticketId: 't-val', assignmentId: 'a-val', plan, revision: 1, phase: 'executing',
        state: batchState, startedAt: 1000, deadline: null, error: null,
      }
      const mkBinding = (step: string, round: number) => ({
        ticketId: 't-val', assignmentId: 'a-val', step, round, sessionId: `wf-val-${round}`,
        identity: { agent: 'dsh' as const, route: { provider: 'p', model: 'm' } }, permission: 'accept-edits' as const,
      })
      const origin = { root: '/repo', commonDir: '/repo/.git', gitDir: '/repo/.git', ref: 'refs/heads/main', base: 'a'.repeat(40) }
      const baseBatch: BatchRecord = {
        assignmentId: 'a-val', firstRound: 2, id: randomUUID(), resolution: 'active', cleanupPending: true,
        checkpoint: {
          version: 1,
          turns: [
            { step: 'w1', round: 2, phase: 'queued', audit: null },
            { step: 'w2', round: 3, phase: 'queued', audit: null },
            { step: 'ask', round: 4, phase: 'input', audit: null },
          ],
          git: { kind: 'open', origin },
          dropRound: null,
          delivery: null,
        },
      }
      const emptyAttempts = new Map<number, Attempt>()
      expect(() => validateActiveBatch(baseRun, baseBatch, emptyAttempts)).not.toThrow()

      // 1. More than one `ready` turn outside `state.received` -> WorkflowCorruptError
      const twoReadyAttempts = new Map<number, Attempt>([
        [2, { assignmentId: 'a-val', step: 'w1', round: 2, binding: mkBinding('w1', 2), output: { note: 'ok1' }, decision: null, review: 'none', routed: false, updatedAt: 1001 }],
        [3, { assignmentId: 'a-val', step: 'w2', round: 3, binding: mkBinding('w2', 3), output: { note: 'ok2' }, decision: null, review: 'none', routed: false, updatedAt: 1002 }],
      ])
      expect(() => validateActiveBatch(baseRun, {
        ...baseBatch,
        checkpoint: {
          ...baseBatch.checkpoint,
          turns: [
            { step: 'w1', round: 2, phase: 'ready', audit: { kind: 'empty' } },
            { step: 'w2', round: 3, phase: 'ready', audit: { kind: 'empty' } },
            { step: 'ask', round: 4, phase: 'input', audit: null },
          ],
        },
      }, twoReadyAttempts)).toThrow(WorkflowCorruptError)

      // 2. `git.kind === 'needs_base'` coexisting with a writable turn in `executing` -> WorkflowCorruptError
      const execAttempts = new Map<number, Attempt>([
        [2, { assignmentId: 'a-val', step: 'w1', round: 2, binding: mkBinding('w1', 2), output: null, decision: null, review: 'none', routed: false, updatedAt: 1001 }],
      ])
      expect(() => validateActiveBatch(baseRun, {
        ...baseBatch,
        checkpoint: {
          ...baseBatch.checkpoint,
          git: { kind: 'needs_base' },
          turns: [
            { step: 'w1', round: 2, phase: 'executing', audit: null },
            { step: 'w2', round: 3, phase: 'queued', audit: null },
            { step: 'ask', round: 4, phase: 'input', audit: null },
          ],
        },
      }, execAttempts)).toThrow(WorkflowCorruptError)

      // 3. `delivery.round` pointing to an `input` turn -> WorkflowCorruptError
      expect(() => validateActiveBatch(baseRun, {
        ...baseBatch,
        checkpoint: { ...baseBatch.checkpoint, delivery: { inputId: 'in-1', round: 4 } },
      }, emptyAttempts)).toThrow(WorkflowCorruptError)

      // 4. Persisted live multi-turn run WITHOUT an active `workflow_batches` row -> SqliteWorkflowStore.get() throws WorkflowCorruptError!
      store.workflows.bind('t-val', plan)
      store.workflows.insert(baseRun)
      store.workflows.put({
        assignmentId: 'a-val', step: 'entry', round: 1, binding: null, output: { note: 'go' },
        decision: { assignment_id: 'a-val', step: 'entry', round: 1, revision: 0, action: 'input', value: 'go' },
        review: 'none', routed: true, updatedAt: 999,
      })
      expect(() => store.workflows.get('a-val')).toThrow(WorkflowCorruptError)
    } finally {
      store.close()
    }
  })
})
