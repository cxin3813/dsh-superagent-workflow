/** End-to-end serial WorkflowExecutor tests: dispatch, input/auto/review/done, send-back/limits, HTTP decisions, concurrency, cancellation, and crash recovery. */
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Summary } from '../src/app/workflow-library.ts'
import { approvalOf, INPUT_DRAFT } from './fixtures/workflow.ts'
import { Store } from '../src/app/store.ts'
import { latestAssignment, liveTicket, runningAssignment } from '../src/core/index.ts'
import { feishu, startRuntime, type Host } from './fixtures/host.ts'
import type { Trigger } from '../src/core/index.ts'

const hosts: Host[] = []
const dirs: string[] = []
afterEach(async () => {
  while (hosts.length) await hosts.pop()!.stop()
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true })
  vi.restoreAllMocks()
})

const FULL_YAML = `format: 2
name: 串行研发审阅流
description: input -> auto -> review -> done
limits:
  send_back: 2
  parallel: 3
  max_rounds: 6
steps:
  - id: scope
    name: 确认范围
    mode: input
    output: note
    input:
      choices: [仅后端, 全栈]
      required: true
    prompt: 请确认本次变更范围
    next: build
  - id: build
    name: 代码实现
    mode: auto
    output: note
    prompt: 实现功能并自检
    options:
      model_hint: coder
      permission: accept-edits
    next: review
  - id: review
    name: 独立审阅
    mode: review
    output: document
    prompt: 审阅改动并输出 Markdown 结论
    options:
      review_of: [build]
      model_hint: reviewer
      permission: read-only
    branches:
      - label: 通过
        end: done
      - label: 放弃
        end: dropped
      - label: 返工
        to: build
        limit: 2
`

const SELF_LOOP_YAML = `format: 2
name: 自回退流
description: 测试自回退、send_back 限制与 max_minutes
limits:
  send_back: 2
  max_rounds: 5
  max_minutes: 1
steps:
  - id: work
    name: 工作
    mode: auto
    output: note
    prompt: 持续改进
    branches:
      - label: 完成
        end: done
      - label: 重做
        to: work
        limit: 1
`

const CANDIDATES = [
  { agent: 'dsh', route: { provider: 'p1', model: 'coder-m' }, hints: ['coder'] },
  { agent: 'dsh', route: { provider: 'p2', model: 'reviewer-m' }, hints: ['reviewer'] },
]

function githubIssue(id: string, text: string): Trigger {
  return {
    id: `github:issue-${id}`,
    source: 'github',
    threads: [{ source: 'github', id }],
    actor: { source: 'github', id: 'alice' },
    human: true,
    addressed: 'mention',
    at: `2026-09-09T00:00:0${id}.000Z`,
    text: `@agent-bot ${text}`,
    channel: { source: 'github', thread: `github:${id}`, address: { number: id } },
    meta: { number: Number(id), kind: 'issue' },
  }
}

describe('WorkflowExecutor end-to-end serial lifecycle', () => {
  it('runs input -> auto -> review -> done without holding slots on waits or fabricating session links', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{ id: 'full-wf', source: 'feishu', cap: 'accept-edits', candidates: CANDIDATES, yaml: FULL_YAML }],
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 做一下需求'))
    // Only workflow run exists; no worker- session and no wf- agent created yet because step 1 is `input`.
    expect([...h.agents.keys()].filter(id => id.startsWith('worker-') || id.startsWith('wf-'))).toEqual([])
    expect(h.runtime.executor.activeCount()).toBe(0)

    // Ticket detail & summary views must NOT fabricate worker-<id> link during input step.
    const detailInput = await h.api('GET', `tickets/${ticket.id}`)
    expect(detailInput.status).toBe(200)
    expect(detailInput.body.sessionId).toBe('')
    expect((detailInput.body.assignments as Record<string, unknown>[])[0]).not.toHaveProperty('ref')

    // GET workflow shows input pause point.
    const wf1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect(wf1.status).toBe(200)
    expect(wf1.body).toMatchObject({
      workflow_id: 'full-wf',
      phase: 'input',
      lastOutput: null,
      current: { step: 'scope', round: 1, choices: ['仅后端', '全栈'], required: true, session_id: null },
    })

    // Ordinary human chat message must NOT answer input or approve review.
    h.runtime.receive(feishu('2', '仅后端', { mentions: [], root_id: 'om_1', parent_id: 'om_1' }))
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input')
    expect(h.runtime.store.tickets.get(ticket.id)!.undelivered.length).toBeGreaterThan(0)

    // Invalid choice -> 400; empty required -> 400; wrong revision -> 409; missing header -> 403.
    const assignId = String(wf1.body.assignment_id)
    const rev1 = Number(wf1.body.revision)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, { assignment_id: assignId, step: 'scope', round: 1, revision: rev1, action: 'input', value: '其他' })).status).toBe(400)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, { assignment_id: assignId, step: 'scope', round: 1, revision: rev1, action: 'input', value: '' })).status).toBe(400)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, { assignment_id: assignId, step: 'scope', round: 1, revision: rev1 + 1, action: 'input', value: '仅后端' })).status).toBe(409)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, { assignment_id: assignId, step: 'scope', round: 1, revision: rev1, action: 'input', value: '仅后端' }, { 'x-orchestrator-request': undefined })).status).toBe(403)

    // Double submission: first succeeds (200), second fails (409).
    const payload = { assignment_id: assignId, step: 'scope', round: 1, revision: rev1, action: 'input', value: '仅后端' }
    const [r1, r2] = await Promise.all([
      h.api('POST', `tickets/${ticket.id}/workflow`, payload),
      h.api('POST', `tickets/${ticket.id}/workflow`, payload),
    ])
    expect([r1.status, r2.status].sort()).toEqual([200, 409])

    // Wait for step 2 (`build`, auto) to enter `executing`.
    await vi.waitFor(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('executing')
      expect((v.body.current as { step: string }).step).toBe('build')
    })

    // The held human follow-up message from step 1 (`om_2`) is now delivered to step 2's wf-* session!
    const wf2 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const buildSession = (wf2.body.current as { session_id: string }).session_id
    expect(buildSession).toMatch(/^wf-/)
    expect(h.runtime.executor.activeCount()).toBe(1)
    await vi.waitFor(() => {
      expect(h.runtime.store.tickets.get(ticket.id)!.undelivered).toEqual([])
    })
    // Ticket detail now shows the real wf-* session id.
    expect((await h.api('GET', `tickets/${ticket.id}`)).body.sessionId).toBe(buildSession)
    // Task message contains step 1's input value.
    const buildPrompt = h.relays(buildSession)[0]!
    expect(buildPrompt.completed_outputs).toEqual([expect.objectContaining({ step: 'scope', round: 1, input_value: '仅后端' })])

    // Step 2 submits report -> waits for idle -> advances to step 3 (`review`).
    expect(await h.runTool(buildSession, 'report_step', { note: '已完成后端改动' })).toEqual({ accepted: true })
    h.idleAgent(buildSession)
    await vi.waitFor(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('executing')
      expect((v.body.current as { step: string }).step).toBe('review')
    })

    // Step 3 (`review`) submits full Markdown document -> goes idle -> pauses in `review` WITHOUT advancing!
    const wf3 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const reviewSession = (wf3.body.current as { session_id: string }).session_id
    const docBody = '# 审阅结论\n- 覆盖所有边界\n- 可合入'
    expect(await h.runTool(reviewSession, 'report_step', { outcome: '通过', document: docBody, note: '建议通过' })).toEqual({ accepted: true })
    h.idleAgent(reviewSession)
    await vi.waitFor(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('review')
    })

    // Slot is released while waiting for human review, full Markdown document is readable via GET, and ticket is still live!
    expect(h.runtime.executor.activeCount()).toBe(0)
    expect(liveTicket(h.runtime.store.tickets.get(ticket.id)!)).toBe(true)
    const wfReview = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect(wfReview.body.current).toMatchObject({
      step: 'review',
      round: 3,
      back: ['返工'],
      outcomes: ['通过', '放弃', '返工'],
      output: { outcome: '通过', document: docBody, note: '建议通过' },
    })

    // Human approves -> settles to `done`, ends ticket as `completed` (not overwritten by Engine's sync `stop`), exposes `lastOutput`!
    const approve = await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: assignId,
      step: 'review',
      round: 3,
      revision: Number(wfReview.body.revision),
      action: 'approve',
    })
    expect(approve).toEqual({ status: 200, body: { accepted: true } })

    const wfDone = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect(wfDone.body).toMatchObject({
      phase: 'done',
      current: null,
      lastOutput: { outcome: '通过', document: docBody, note: '建议通过' },
    })
    expect(h.runtime.store.tickets.get(ticket.id)!.ended?.outcome).toBe('completed')
  })

  it('handles review send_back, invalidated output exclusion, back-limit exhaustion, and dropped terminal preservation', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{ id: 'full-wf', source: 'feishu', cap: 'accept-edits', candidates: CANDIDATES, yaml: FULL_YAML }],
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 实现与打回'))
    const v1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const assignId = String(v1.body.assignment_id)
    // Pass input step.
    await h.api('POST', `tickets/${ticket.id}/workflow`, { assignment_id: assignId, step: 'scope', round: 1, revision: Number(v1.body.revision), action: 'input', value: '全栈' })
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('executing'))

    // Round 2: build -> review#3
    let v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const build2 = (v.body.current as { session_id: string }).session_id
    await h.runTool(build2, 'report_step', { note: '旧实现 v1' })
    h.idleAgent(build2)
    await vi.waitFor(async () => {
      const cur = (await h.api('GET', `tickets/${ticket.id}/workflow`)).body.current as { step: string; session_id: string | null } | null
      expect(cur?.step).toBe('review')
      expect(cur?.session_id).toBeTruthy()
    })

    v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const rev3 = (v.body.current as { session_id: string }).session_id
    await h.runTool(rev3, 'report_step', { outcome: '通过', document: '# 审阅 v1' })
    h.idleAgent(rev3)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('review'))

    // Non-back outcome in send_back is rejected with 400.
    v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: assignId, step: 'review', round: 3, revision: Number(v.body.revision), action: 'send_back', outcome: '通过', comment: '不行',
    })).status).toBe(400)

    // Valid send_back (`返工`) with comment -> transitions to build#4!
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: assignId, step: 'review', round: 3, revision: Number(v.body.revision), action: 'send_back', outcome: '返工', comment: '补取消断言',
    })).status).toBe(200)

    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(cur.body.phase).toBe('executing')
      expect((cur.body.current as { round: number }).round).toBe(4)
    })

    // Round 4 (`build#4`) receives the send_back comment and does NOT receive invalidated `build#2` output in `completed_outputs`!
    v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const build4 = (v.body.current as { session_id: string }).session_id
    const build4Msg = h.relays(build4)[0]!
    expect(build4Msg.send_back).toMatchObject({ from_step: 'review', round: 3, outcome: '返工', comment: '补取消断言' })
    expect((build4Msg.completed_outputs as { step: string }[]).map(o => o.step)).toEqual(['scope'])

    // Round 4 completes -> review#5 -> model proposes `放弃` -> human approves -> `dropped` preserved!
    await h.runTool(build4, 'report_step', { note: '确认需求无效' })
    h.idleAgent(build4)
    await vi.waitFor(async () => expect(((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.current as { round: number } | null)?.round).toBe(5))

    v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const rev5 = (v.body.current as { session_id: string }).session_id
    // Review#5 sees ONLY build#4 (not build#2!).
    const rev5Outputs = h.relays(rev5)[0]!.completed_outputs as { step: string; round: number }[]
    expect(rev5Outputs.find(o => o.step === 'build')?.round).toBe(4)

    await h.runTool(rev5, 'report_step', { outcome: '放弃', document: '# 结论\n建议放弃。' })
    h.idleAgent(rev5)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('review'))

    v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: assignId, step: 'review', round: 5, revision: Number(v.body.revision), action: 'approve',
    })).status).toBe(200)

    const finalView = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect(finalView.body.phase).toBe('dropped')
    expect(h.runtime.store.tickets.get(ticket.id)!.ended?.outcome).toBe('dropped')
  })

  it('enforces self-loop send_back limits and max_minutes expiration without forging router limited.by', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{ id: 'loop-wf', source: 'feishu', cap: 'read-only', candidates: CANDIDATES, yaml: SELF_LOOP_YAML }],
    })
    hosts.push(h)

    // Ticket 1: hits send_back limit (limit: 1 on `重做`).
    const t1 = await h.acceptedTicket(feishu('1', '@bot 测试自回退超限'))
    let v = await h.api('GET', `tickets/${t1.ticket.id}/workflow`)
    const s1 = (v.body.current as { session_id: string }).session_id
    await h.runTool(s1, 'report_step', { outcome: '重做', note: '第一次重做' })
    h.idleAgent(s1)
    await vi.waitFor(async () => expect(((await h.api('GET', `tickets/${t1.ticket.id}/workflow`)).body.current as { round: number } | null)?.round).toBe(2))

    v = await h.api('GET', `tickets/${t1.ticket.id}/workflow`)
    const s2 = (v.body.current as { session_id: string }).session_id
    await h.runTool(s2, 'report_step', { outcome: '重做', note: '第二次重做应超限' })
    h.idleAgent(s2)
    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${t1.ticket.id}/workflow`)
      expect(cur.body.phase).toBe('limited')
      expect(String(cur.body.error)).toContain('send_back')
    })
    // Human follow-up on blocked/limited workflow does NOT re-run external work, and keeps retryable!
    h.runtime.receive(feishu('2', '我来补充信息', { mentions: [], root_id: 'om_1', parent_id: 'om_1' }))
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${t1.ticket.id}/workflow`)).body.phase).toBe('limited')
    const afterFollowup = await h.api('GET', `tickets/${t1.ticket.id}`)
    expect((afterFollowup.body.actions as { retry: boolean }).retry).toBe(true)

    // Ticket 2: max_minutes expiration sets phase='expired', router status='aborted', ticket report='blocked'.
    const t2 = await h.acceptedTicket(feishu('3', '@bot 测试超时'))
    const assign2 = latestAssignment(t2.ticket)!.id
    // Move persisted deadline into the past and trigger workflow effect.
    h.runtime.store.db.prepare('UPDATE workflow_runs SET deadline = ? WHERE assignment_id = ?').run(Date.now() - 1000, assign2)
    h.runtime.effects.enqueue('workflow', assign2, { ticketId: t2.ticket.id, assignmentId: assign2 })
    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${t2.ticket.id}/workflow`)
      expect(cur.body.phase).toBe('expired')
      expect(String(cur.body.error)).toContain('max_minutes')
    })
    expect(h.runtime.store.workflows.get(assign2)?.state.status).toEqual({ kind: 'aborted' })
    expect(h.runtime.store.tickets.get(t2.ticket.id)!.assignments.at(-1)?.report?.state).toBe('blocked')
  })

  it('blocks silent completion when an unhandled human message arrives before terminal done and allows explicit retry', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'single-review',
        source: 'feishu',
        cap: 'read-only',
        candidates: CANDIDATES,
        yaml: `format: 2
name: 单步审阅
description: 单步审阅
steps:
  - id: inspect
    name: 检查
    mode: review
    output: document
    prompt: 检查并提交文档
    next: done
`,
      }],
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 检查一下'))
    const v1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const s1 = (v1.body.current as { session_id: string }).session_id
    await h.runTool(s1, 'report_step', { document: '# 报告\n一切正常。' })
    h.idleAgent(s1)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('review'))

    // A new human follow-up arrives while paused in `review` (never delivered to the closed model session).
    h.runtime.receive(feishu('2', '等等，顺便检查权限表', { mentions: [], root_id: 'om_1', parent_id: 'om_1' }))
    await h.runtime.idle()
    expect(h.runtime.store.tickets.get(ticket.id)!.undelivered.length).toBeGreaterThan(0)

    // Approving now MUST block instead of silently closing the ticket as ready!
    const vRev = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect((await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: String(vRev.body.assignment_id),
      step: 'inspect',
      round: 1,
      revision: Number(vRev.body.revision),
      action: 'approve',
    })).status).toBe(200)

    const vBlocked = await h.api('GET', `tickets/${ticket.id}/workflow`)
    expect(vBlocked.body.phase).toBe('blocked')
    expect(String(vBlocked.body.error)).toContain('unhandled human')
    expect(vBlocked.body.lastOutput).toEqual({ document: '# 报告\n一切正常。' })
    expect(liveTicket(h.runtime.store.tickets.get(ticket.id)!)).toBe(true)

    // Explicit retry starts a new assignment/run on the existing workspace with a workspace inspection note!
    const retryRes = await h.api('POST', `tickets/${ticket.id}/retry`)
    expect(retryRes).toEqual({ status: 200, body: { retried: true } })
    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(cur.body.phase).toBe('executing')
      expect(cur.body.assignment_id).not.toBe(vRev.body.assignment_id)
    })
    const vRetry = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const retrySession = (vRetry.body.current as { session_id: string }).session_id
    expect(h.relays(retrySession)[0]!.workspace_note).toEqual(expect.stringContaining('Inspect existing files'))
  })

  it('shares maxWorkers=1 between DSH and workflow tickets, respects pause/resume, and handles cancellation during prepare', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'feishu-wf',
        source: 'feishu',
        cap: 'read-only',
        candidates: CANDIDATES,
        yaml: `format: 2
name: 飞书单步
description: 单步
steps:
  - id: run
    name: 执行
    mode: auto
    output: note
    prompt: 执行
    next: done
`,
      }],
    })
    hosts.push(h)

    // Set maxWorkers = 1 and configure a prepare command so hooks.prepare can pause prepare.
    const settings = h.runtime.store.settings()
    h.runtime.store.saveSettings({ ...settings, executor: { ...settings.executor, maxWorkers: 1, prepare: 'echo prep' } })

    // 1. Hold prepare with a controllable Promise, then cancel the ticket mid-prepare!
    const prepGate = Promise.withResolvers<void>()
    h.hooks.prepare = prepGate.promise
    const tCancel = feishu('1', '@bot 准备中取消')
    h.runtime.receive(tCancel)
    await h.runtime.idle()
    const accepted = await h.route({ kind: 'accept', trigger_id: tCancel.id, title: 'Cancel in prepare', worktree_name: 'cancel-prep', acknowledgement: '收到。' })
    const cancelTicketId = (accepted.ticket as { ticket_id: string }).ticket_id
    // Wait until workflow launch enters prepare (holding the 1 slot).
    await vi.waitFor(() => expect(h.runtime.executor.activeCount()).toBe(1))
    // Stop ticket while prepare is still blocked.
    h.runtime.engine.stopTicket(cancelTicketId, 'user cancelled during prepare')
    prepGate.resolve()
    h.hooks.prepare = undefined
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${cancelTicketId}/workflow`)).body.phase).toBe('aborted')
    expect(h.runtime.executor.activeCount()).toBe(0)

    // 2. Mix regular GitHub DSH ticket (unbound) and Feishu workflow ticket under maxWorkers = 1!
    const gh = githubIssue('4', '普通工单')
    h.runtime.receive(gh)
    await h.runtime.idle()
    const ghAcc = await h.route({ kind: 'accept', trigger_id: gh.id, title: 'GH regular', worktree_name: 'gh-reg', acknowledgement: '收到。' })
    const ghId = (ghAcc.ticket as { ticket_id: string }).ticket_id
    await vi.waitFor(() => expect(h.agents.has(`worker-${ghId}`)).toBe(true))
    expect(h.runtime.executor.activeCount()).toBe(1)

    // Now accept a workflow ticket: it must stay `queued` because DSH holds the only worker slot!
    const wfTrig = feishu('5', '@bot 排队等槽')
    h.runtime.receive(wfTrig)
    await h.runtime.idle()
    const wfAcc = await h.route({ kind: 'accept', trigger_id: wfTrig.id, title: 'WF queued', worktree_name: 'wf-q', acknowledgement: '收到。' })
    const wfId = (wfAcc.ticket as { ticket_id: string }).ticket_id
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${wfId}/workflow`)).body.phase).toBe('queued'))
    expect([...h.agents.keys()].filter(id => id.startsWith('wf-'))).toEqual([])

    // Free DSH slot -> workflow ticket acquires the slot and enters `executing`!
    await h.runTool(`worker-${ghId}`, 'orchestrator_report', { state: 'ready', summary: 'GH done.' })
    h.idleAgent(`worker-${ghId}`)
    // Trigger immediate pass so effects retry queued workflow without waiting for backoff timer.
    h.runtime.store.db.prepare("UPDATE effect SET due = 0 WHERE kind = 'workflow'").run()
    h.runtime.effects.kick()
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${wfId}/workflow`)).body.phase).toBe('executing'))
    expect(h.runtime.executor.activeCount()).toBe(1)

    // Rollback of a transaction calling stop() must NOT cancel the live wf session!
    const activeWf = await h.api('GET', `tickets/${wfId}/workflow`)
    const wfSession = (activeWf.body.current as { session_id: string }).session_id
    const cancelSpy = h.agents.get(wfSession)!.cancel
    expect(() => h.runtime.store.atomic(() => {
      h.runtime.workflow.stop(h.runtime.store.tickets.get(wfId)!, runningAssignment(h.runtime.store.tickets.get(wfId)!)!, 'rolled back')
      throw new Error('force rollback')
    })).toThrow('force rollback')
    expect(cancelSpy).not.toHaveBeenCalled()
    expect((await h.api('GET', `tickets/${wfId}/workflow`)).body.phase).toBe('executing')
  })

  it('recovers every persisted phase across process restart: submitted settles once, executing fails safely, queued/review/input resume, and snapshots stay immutable', async () => {
    const sharedDir = mkdtempSync(join(tmpdir(), 'wf-restart-'))
    dirs.push(sharedDir)

    const twoStepYaml = `format: 2
name: 恢复测试流
description: 两步自动流
steps:
  - id: s1
    name: 第一步
    mode: auto
    output: note
    prompt: 执行第一步
    next: s2
  - id: s2
    name: 第二步
    mode: review
    output: document
    prompt: 执行第二步审阅
    next: done
`
    // Start instance #1 with keepDirectory=true.
    const h1 = await startRuntime({
      directory: sharedDir,
      keepDirectory: true,
      approveCatalog: true, workflows: [{ id: 'rec-wf', source: 'feishu', cap: 'read-only', candidates: CANDIDATES, yaml: twoStepYaml }],
    })

    // Ticket A & Ticket B accepted first while unpaused.
    const tA = await h1.acceptedTicket(feishu('1', '@bot 票A提交后崩溃'))
    const tB = await h1.acceptedTicket(feishu('2', '@bot 票B执行中崩溃'))
    expect((await h1.api('GET', `tickets/${tB.ticket.id}/workflow`)).body.phase).toBe('executing')

    // Ticket C: receive & evaluate first, then pause right before accepting so it stays `queued` on restart.
    const trigC = feishu('3', '@bot 票C排队中重启')
    h1.runtime.receive(trigC)
    await h1.runtime.pump()
    await h1.runtime.idle()
    await h1.runtime.settings.pause(true, 'panel')
    const accC = await h1.route({ kind: 'accept', trigger_id: trigC.id, title: 'Ticket C', worktree_name: 'ticket-c', acknowledgement: '收到。' })
    const tCId = (accC.ticket as { ticket_id: string }).ticket_id
    expect((await h1.api('GET', `tickets/${tCId}/workflow`)).body.phase).toBe('queued')

    // Ticket A: submit `report_step` right before shutdown (simulating crash while agent is still running after submit!).
    const vA = await h1.api('GET', `tickets/${tA.ticket.id}/workflow`)
    const sA = (vA.body.current as { session_id: string }).session_id
    expect(await h1.runTool(sA, 'report_step', { note: 'A第一步已交卷' })).toEqual({ accepted: true })
    expect((await h1.api('GET', `tickets/${tA.ticket.id}/workflow`)).body.phase).toBe('submitted')

    // Also enqueue a stale legacy `launch` effect for Ticket A to confirm DshExecutor ignores bound tickets on restart!
    h1.runtime.effects.enqueue('launch', latestAssignment(tA.ticket)!.id, { ticketId: tA.ticket.id, assignmentId: latestAssignment(tA.ticket)!.id })

    // Shut down instance #1 (preserving committed DB state, NOT marking runs aborted!).
    await h1.stop()

    // Modify workflows.json before restart: existing bound tickets MUST keep their persisted snapshot!
    writeFileSync(join(sharedDir, 'workflows.json'), JSON.stringify([{
      id: 'changed-wf', source: 'feishu', cap: 'read-only', candidates: CANDIDATES,
      yaml: 'format: 2\nname: 新配置\ndescription: 新\nsteps:\n  - id: only\n    name: 仅一步\n    prompt: 新\n    next: done\n',
    }]))

    // Start instance #2 on the SAME stateDir!
    const h2 = await startRuntime({ directory: sharedDir })
    hosts.push(h2)
    await h2.runtime.settings.pause(false, 'panel')
    h2.runtime.store.db.prepare("UPDATE effect SET due = 0 WHERE kind = 'workflow'").run()
    h2.runtime.effects.kick()
    await h2.runtime.pump()

    // Ticket A (`submitted`): settles ONCE directly into `s2` (round 2) without re-running `s1` and without spawning `worker-`!
    await vi.waitFor(async () => {
      const curA = await h2.api('GET', `tickets/${tA.ticket.id}/workflow`)
      expect(curA.body.workflow_id).toBe('rec-wf')
      expect(curA.body.phase).toBe('executing')
      expect(curA.body.current).toMatchObject({ step: 's2', round: 2 })
    })
    expect(h2.agents.has(`worker-${tA.ticket.id}`)).toBe(false)
    expect(h2.runtime.store.workflows.attempts(latestAssignment(tA.ticket)!.id).map(a => [a.step, a.round, a.routed]))
      .toEqual([['s1', 1, true], ['s2', 2, false]])

    // Ticket B (`executing` crash): marked `failed` with inspect-workspace guidance (never blindly re-prompted!).
    const curB = await h2.api('GET', `tickets/${tB.ticket.id}/workflow`)
    expect(curB.body.phase).toBe('failed')
    expect(String(curB.body.error)).toContain('interrupted during execution')

    // Ticket C (`queued` before restart): resumes cleanly and executes `s1` under its original `rec-wf` snapshot!
    await vi.waitFor(async () => {
      const curC = await h2.api('GET', `tickets/${tCId}/workflow`)
      expect(curC.body.workflow_id).toBe('rec-wf')
      expect(curC.body.phase).toBe('executing')
      expect(curC.body.current).toMatchObject({ step: 's1', round: 1 })
    })
  })

  it('fails an executing step when the agent goes idle after consuming the initial prompt without calling report_step, and isolates corrupt runs per ticket', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'fail-idle-wf',
        source: 'feishu',
        cap: 'read-only',
        candidates: CANDIDATES,
        yaml: 'format: 2\nname: IdleCheck\ndescription: D\nsteps:\n  - id: s1\n    name: S1\n    prompt: P\n    next: done\n',
      }],
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 未调用report_step'))
    const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const sessionId = (v.body.current as { session_id: string }).session_id
    // Agent goes idle after consuming the prompt without calling report_step -> failed!
    h.idleAgent(sessionId)
    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(cur.body.phase).toBe('failed')
      expect(String(cur.body.error)).toContain('without calling report_step')
    })

    // Corrupt row isolation: keep a healthy workflow ticket AND a regular GitHub DSH ticket running alongside a corrupted workflow ticket.
    const healthyWf = await h.acceptedTicket(feishu('2', '@bot 健康工作流票'))
    const ghTrig = githubIssue('7', '健康普通票')
    h.runtime.receive(ghTrig)
    await h.runtime.idle()
    const ghAcc = await h.route({ kind: 'accept', trigger_id: ghTrig.id, title: 'Healthy GH', worktree_name: 'healthy-gh', acknowledgement: '收到。' })
    const ghId = (ghAcc.ticket as { ticket_id: string }).ticket_id
    await vi.waitFor(() => expect(h.agents.has(`worker-${ghId}`)).toBe(true))

    const corruptWf = await h.acceptedTicket(feishu('3', '@bot 损坏隔离测试'))
    const aCorrupt = latestAssignment(corruptWf.ticket)!.id
    h.runtime.store.db.prepare("UPDATE workflow_runs SET state = '{\"status\":{\"kind\":\"running\"},\"rounds\":1,\"batch\":[],\"received\":[],\"completed\":[],\"backs\":[]}' WHERE assignment_id = ?").run(aCorrupt)

    await h.runtime.workflow.resume()
    // Corrupted ticket is isolated and marked failed.
    expect(h.runtime.store.tickets.get(corruptWf.ticket.id)!.assignments.at(-1)?.report?.state).toBe('failed')
    expect(h.runtime.store.db.prepare('SELECT phase FROM workflow_runs WHERE assignment_id = ?').get(aCorrupt)).toEqual({ phase: 'failed' })
    // Healthy workflow ticket still has its valid state, can be retried/advanced, and regular DSH ticket keeps working normally!
    expect(liveTicket(h.runtime.store.tickets.get(ghId)!)).toBe(true)
    expect(h.agents.has(`worker-${ghId}`)).toBe(true)
    // Healthy workflow ticket was in `executing` during resume (marked failed by crash semantics), so verify it can explicitly retry & finish `done`!
    expect((await h.api('POST', `tickets/${healthyWf.ticket.id}/retry`)).status).toBe(200)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${healthyWf.ticket.id}/workflow`)).body.phase).toBe('executing'))
    const healthySession = ((await h.api('GET', `tickets/${healthyWf.ticket.id}/workflow`)).body.current as { session_id: string }).session_id
    expect(await h.runTool(healthySession, 'report_step', { note: '健康票完成' })).toEqual({ accepted: true })
    h.idleAgent(healthySession)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${healthyWf.ticket.id}/workflow`)).body.phase).toBe('done'))
  })

  it('isolates a corrupted workflow_bindings.plan row so Runtime startup, DSH tickets, and healthy workflows keep running', async () => {
    const sharedDir = mkdtempSync(join(tmpdir(), 'wf-corrupt-binding-'))
    dirs.push(sharedDir)

    const simpleYaml = 'format: 2\nname: Simple\ndescription: D\nsteps:\n  - id: s1\n    name: S1\n    mode: input\n    prompt: P\n    next: done\n'
    const h1 = await startRuntime({
      directory: sharedDir,
      keepDirectory: true,
      approveCatalog: true, workflows: [{ id: 'simple-wf', source: 'feishu', cap: 'read-only', candidates: CANDIDATES, yaml: simpleYaml }],
    })

    const badTicket = await h1.acceptedTicket(feishu('1', '@bot 绑定损坏票'))
    const goodTicket = await h1.acceptedTicket(feishu('2', '@bot 正常绑定票'))
    await h1.stop()

    // Directly corrupt `workflow_bindings.plan` for `badTicket` with valid JSON that violates WorkflowSchema!
    const db = new Store(join(sharedDir, 'orchestrator.sqlite'))
    db.db.prepare("UPDATE workflow_bindings SET plan = '{\"corrupt\":true}' WHERE ticket_id = ?").run(badTicket.ticket.id)
    db.close()

    // Restart Runtime: MUST start cleanly without throwing!
    const h2 = await startRuntime({ directory: sharedDir })
    hosts.push(h2)
    await h2.runtime.pump()

    // Corrupted binding ticket is isolated as failed.
    expect(h2.runtime.store.tickets.get(badTicket.ticket.id)!.assignments.at(-1)?.report?.state).toBe('failed')
    expect(h2.runtime.store.db.prepare('SELECT phase FROM workflow_runs WHERE assignment_id = ?').get(latestAssignment(badTicket.ticket)!.id)).toEqual({ phase: 'failed' })

    // Healthy workflow ticket remains intact and completable!
    const goodView = await h2.api('GET', `tickets/${goodTicket.ticket.id}/workflow`)
    expect(goodView.status).toBe(200)
    expect(goodView.body.phase).toBe('input')
    expect((await h2.api('POST', `tickets/${goodTicket.ticket.id}/workflow`, {
      assignment_id: String(goodView.body.assignment_id), step: 's1', round: 1, revision: Number(goodView.body.revision), action: 'input', value: 'ok',
    })).status).toBe(200)
    expect((await h2.api('GET', `tickets/${goodTicket.ticket.id}/workflow`)).body.phase).toBe('done')

    // Regular GitHub DSH ticket can still be accepted, launched, and counted in WorkerSlots without throwing!
    const gh = githubIssue('9', '正常普通单')
    h2.runtime.receive(gh)
    await h2.runtime.idle()
    const ghRes = await h2.route({ kind: 'accept', trigger_id: gh.id, title: 'Normal DSH', worktree_name: 'normal-dsh', acknowledgement: '收到。' })
    const ghId = (ghRes.ticket as { ticket_id: string }).ticket_id
    await vi.waitFor(() => expect(h2.agents.has(`worker-${ghId}`)).toBe(true))
    expect(h2.runtime.executor.activeCount()).toBe(1)
  })

  it('handles cancellation across executing, submitted, input/review waits, model resolution, and retry cleanup serialization', async () => {
    const modelGate = { gate: undefined as PromiseWithResolvers<void> | undefined }
    const h = await startRuntime({
      approveCatalog: true, workflows: [{ id: 'cancel-wf', source: 'feishu', cap: 'accept-edits', candidates: CANDIDATES, yaml: FULL_YAML }],
      resolveModel: async value => {
        if (modelGate.gate) await modelGate.gate.promise
        return value
      },
    })
    hosts.push(h)

    // (c1) Cancel during `input` wait point: POST decision returns 409 and no session is created.
    const tInput = await h.acceptedTicket(feishu('1', '@bot 输入点取消'))
    const vInput = await h.api('GET', `tickets/${tInput.ticket.id}/workflow`)
    expect(vInput.body.phase).toBe('input')
    h.runtime.engine.stopTicket(tInput.ticket.id, 'cancelled at input')
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${tInput.ticket.id}/workflow`)).body.phase).toBe('aborted')
    expect((await h.api('POST', `tickets/${tInput.ticket.id}/workflow`, {
      assignment_id: String(vInput.body.assignment_id), step: 'scope', round: 1, revision: Number(vInput.body.revision), action: 'input', value: '仅后端',
    })).status).toBe(409)
    expect([...h.agents.keys()].filter(id => id.startsWith('wf-'))).toEqual([])

    // (a) Cancel during `executing`: cancels agent, kills background jobs, frees slot, rejects late report_step with no relay or next round.
    const tExec = await h.acceptedTicket(feishu('2', '@bot 执行中取消'))
    const vExec0 = await h.api('GET', `tickets/${tExec.ticket.id}/workflow`)
    await h.api('POST', `tickets/${tExec.ticket.id}/workflow`, {
      assignment_id: String(vExec0.body.assignment_id), step: 'scope', round: 1, revision: Number(vExec0.body.revision), action: 'input', value: '仅后端',
    })
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tExec.ticket.id}/workflow`)).body.phase).toBe('executing'))
    const vExec1 = await h.api('GET', `tickets/${tExec.ticket.id}/workflow`)
    const execSession = (vExec1.body.current as { session_id: string }).session_id
    const jobId = h.jobs.run(execSession, 'dev-server')
    expect(h.runtime.executor.activeCount()).toBe(1)

    const masterRelaysBeforeStop = h.relays(h.runtime.masterId).length
    h.runtime.engine.stopTicket(tExec.ticket.id, 'cancelled while executing')
    await vi.waitFor(() => expect(h.runtime.executor.activeCount()).toBe(0))
    expect(h.agents.get(execSession)!.cancel).toHaveBeenCalled()
    expect(h.jobs.service.kill).toHaveBeenCalledWith(jobId, execSession, 'cancelled while executing')
    expect((await h.api('GET', `tickets/${tExec.ticket.id}/workflow`)).body.phase).toBe('aborted')

    // Late report_step from stopped session is refused, creates no round 3, and sends no relay.
    expect(await h.runTool(execSession, 'report_step', { note: 'too late' })).toMatchObject({ accepted: false })
    expect(h.runtime.store.workflows.attempts(String(vExec0.body.assignment_id)).map(a => a.round)).toEqual([1, 2])
    expect(h.relays(h.runtime.masterId).length).toBe(masterRelaysBeforeStop)

    // (b) Cancel after `submitted` and BEFORE settlement: idling afterwards must NOT advance to next step (`review`).
    const tSub = await h.acceptedTicket(feishu('3', '@bot 已提交未结算取消'))
    const vSub0 = await h.api('GET', `tickets/${tSub.ticket.id}/workflow`)
    await h.api('POST', `tickets/${tSub.ticket.id}/workflow`, {
      assignment_id: String(vSub0.body.assignment_id), step: 'scope', round: 1, revision: Number(vSub0.body.revision), action: 'input', value: '全栈',
    })
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tSub.ticket.id}/workflow`)).body.phase).toBe('executing'))
    const vSub1 = await h.api('GET', `tickets/${tSub.ticket.id}/workflow`)
    const subSession = (vSub1.body.current as { session_id: string }).session_id
    expect(await h.runTool(subSession, 'report_step', { note: '刚提交' })).toEqual({ accepted: true })
    expect((await h.api('GET', `tickets/${tSub.ticket.id}/workflow`)).body.phase).toBe('submitted')
    h.runtime.engine.stopTicket(tSub.ticket.id, 'cancelled before settle')
    h.idleAgent(subSession)
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${tSub.ticket.id}/workflow`)).body.phase).toBe('aborted')
    expect(h.runtime.store.workflows.attempts(String(vSub0.body.assignment_id)).map(a => a.step)).toEqual(['scope', 'build'])

    // (c2) Cancel during `review` wait point: approve & send_back return 409, no new session created.
    const tRev = await h.acceptedTicket(feishu('4', '@bot 审阅点取消'))
    const vRev0 = await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)
    const revAssign = String(vRev0.body.assignment_id)
    await h.api('POST', `tickets/${tRev.ticket.id}/workflow`, {
      assignment_id: revAssign, step: 'scope', round: 1, revision: Number(vRev0.body.revision), action: 'input', value: '仅后端',
    })
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)).body.phase).toBe('executing'))
    const buildSess = ((await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)).body.current as { session_id: string }).session_id
    await h.runTool(buildSess, 'report_step', { note: 'build ok' })
    h.idleAgent(buildSess)
    await vi.waitFor(async () => {
      const cur = (await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)).body.current as { step: string; session_id: string | null } | null
      expect(cur?.step).toBe('review')
      expect(cur?.session_id).toBeTruthy()
    })
    const revSess = ((await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)).body.current as { session_id: string }).session_id
    await h.runTool(revSess, 'report_step', { outcome: '通过', document: '# ok' })
    h.idleAgent(revSess)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)).body.phase).toBe('review'))
    const vAtReview = await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)
    const agentCountBefore = h.agents.size
    h.runtime.engine.stopTicket(tRev.ticket.id, 'cancelled at review')
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${tRev.ticket.id}/workflow`)).body.phase).toBe('aborted')
    expect((await h.api('POST', `tickets/${tRev.ticket.id}/workflow`, {
      assignment_id: revAssign, step: 'review', round: 3, revision: Number(vAtReview.body.revision), action: 'approve',
    })).status).toBe(409)
    expect((await h.api('POST', `tickets/${tRev.ticket.id}/workflow`, {
      assignment_id: revAssign, step: 'review', round: 3, revision: Number(vAtReview.body.revision), action: 'send_back', outcome: '返工', comment: 'no',
    })).status).toBe(409)
    expect(h.agents.size).toBe(agentCountBefore)

    // (d) Retry while old `wf-*` session cleanup is still pending: new assignment waits (`waitStopping`) before starting its step!
    const tRetry = await h.acceptedTicket(feishu('5', '@bot 重试清理串行化'))
    const vR0 = await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)
    await h.api('POST', `tickets/${tRetry.ticket.id}/workflow`, {
      assignment_id: String(vR0.body.assignment_id), step: 'scope', round: 1, revision: Number(vR0.body.revision), action: 'input', value: '仅后端',
    })
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)).body.phase).toBe('executing'))
    const oldSession = ((await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)).body.current as { session_id: string }).session_id
    // Mark the running step failed (making ticket retryable) while holding the old agent's whenIdle() on a controllable gate!
    const cleanupGate = Promise.withResolvers<void>()
    const oldAgent = h.agents.get(oldSession)!
    Object.defineProperty(oldAgent, 'whenIdle', { value: () => cleanupGate.promise, configurable: true })
    oldAgent.cancel.mockImplementation(() => { /* stay non-idle until cleanupGate resolves */ })
    h.ctx.emit('agent/error', { agent: oldAgent, error: new Error('step failed') } as never)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)).body.phase).toBe('failed'))

    // Trigger retry -> advances new assignment through input -> enters `build` which MUST wait for `cleanupGate`!
    expect((await h.api('POST', `tickets/${tRetry.ticket.id}/retry`)).status).toBe(200)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)).body.phase).toBe('input'))
    const vRNew = await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)
    const newAssignId = String(vRNew.body.assignment_id)
    expect(newAssignId).not.toBe(vR0.body.assignment_id)
    await h.api('POST', `tickets/${tRetry.ticket.id}/workflow`, {
      assignment_id: newAssignId, step: 'scope', round: 1, revision: Number(vRNew.body.revision), action: 'input', value: '仅后端',
    })
    // Wait several microtasks: while old cleanup is still running, the new assignment MUST stay `queued` with NO new wf-* session!
    for (let i = 0; i < 6; i++) await Promise.resolve()
    expect((await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)).body.phase).toBe('queued')
    expect(h.runtime.store.workflows.sessions(newAssignId)).toEqual([])

    // Release old cleanup gate -> new assignment proceeds and creates its fresh wf-* session cleanly!
    cleanupGate.resolve()
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${tRetry.ticket.id}/workflow`)).body.phase).toBe('executing'))
    expect(h.runtime.store.workflows.sessions(newAssignId)).toHaveLength(1)

    // (e) Cancellation during model resolution aborts immediately without waiting for hanging `resolveCallConfig`, and disposed agent releases slot.
    const tModel = await h.acceptedTicket(feishu('6', '@bot 模型解析中取消'))
    const vM0 = await h.api('GET', `tickets/${tModel.ticket.id}/workflow`)
    modelGate.gate = Promise.withResolvers<void>()
    await h.api('POST', `tickets/${tModel.ticket.id}/workflow`, {
      assignment_id: String(vM0.body.assignment_id), step: 'scope', round: 1, revision: Number(vM0.body.revision), action: 'input', value: '仅后端',
    })
    await vi.waitFor(() => expect(h.runtime.executor.activeCount()).toBe(2)) // tRetry + tModel
    // Stop tModel while resolveCallConfig is STILL hanging -> slot frees immediately without resolving modelGate!
    h.runtime.engine.stopTicket(tModel.ticket.id, 'cancelled during model resolve')
    await vi.waitFor(() => expect(h.runtime.executor.activeCount()).toBe(1))
    expect((await h.api('GET', `tickets/${tModel.ticket.id}/workflow`)).body.phase).toBe('aborted')
    modelGate.gate.resolve()
    modelGate.gate = undefined

    // Disposing a running wf-* agent releases its slot in activeCount()!
    const retrySess = h.runtime.store.workflows.sessions(newAssignId)[0]!
    const retryAgent = h.agents.get(retrySess)!
    h.agents.delete(retrySess)
    h.ctx.emit('agent/disposed', { agent: retryAgent } as never)
    expect(h.runtime.executor.activeCount()).toBe(0)
  })

  it('tracks inputsRead timing, delivery failures, follows-bound ready preservation, max_rounds, and inactive_back', async () => {
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'graph-edge-wf',
        source: 'feishu',
        cap: 'read-only',
        candidates: CANDIDATES,
        yaml: `format: 2
name: 边界路由流
description: 测试 max_rounds、inactive_back 与 follows
limits:
  send_back: 3
  max_rounds: 3
steps:
  - id: entry
    name: 入口
    mode: auto
    output: note
    prompt: 分流
    branches:
      - label: direct
        to: check
      - label: via-mid
        to: mid
  - id: mid
    name: 中间步
    mode: auto
    output: note
    prompt: 中间
    next: check
  - id: check
    name: 检查
    mode: auto
    output: note
    prompt: 检查
    branches:
      - label: ok
        end: done
      - label: back-mid
        to: mid
      - label: back-entry
        to: entry
`,
      }],
    })
    hosts.push(h)

    // Ticket 1: `entry -> direct -> check -> back-mid` triggers `blocked` (by inactive_back) because `mid` was skipped!
    const t1 = await h.acceptedTicket(feishu('1', '@bot 测试 inactive_back'))
    let v = await h.api('GET', `tickets/${t1.ticket.id}/workflow`)
    const s1 = (v.body.current as { session_id: string }).session_id

    // Follow-up delivered while executing -> `inputsDelivered` + `inputsRead` recorded once step takes the message!
    const follow = feishu('2', '补充说明', { mentions: [], root_id: 'om_1', parent_id: 'om_1' })
    h.runtime.receive(follow)
    await vi.waitFor(() => {
      const stored = h.runtime.store.tickets.get(t1.ticket.id)!
      expect(stored.undelivered).toEqual([])
      expect(stored.inputs.some(i => i.kind === 'trigger' && i.triggerId === follow.id)).toBe(true)
    })
    h.step(s1)
    await vi.waitFor(() => {
      const inp = h.runtime.store.tickets.get(t1.ticket.id)!.inputs.find(i => i.kind === 'trigger' && i.triggerId === follow.id)
      expect(inp?.kind === 'trigger' && inp.readAt).toBeTruthy()
    })

    await h.runTool(s1, 'report_step', { outcome: 'direct', note: 'skip mid' })
    h.idleAgent(s1)
    await vi.waitFor(async () => {
      const cur = (await h.api('GET', `tickets/${t1.ticket.id}/workflow`)).body.current as { step: string; session_id: string | null } | null
      expect(cur?.step).toBe('check')
      expect(cur?.session_id).toBeTruthy()
    })
    v = await h.api('GET', `tickets/${t1.ticket.id}/workflow`)
    const s2 = (v.body.current as { session_id: string }).session_id
    await h.runTool(s2, 'report_step', { outcome: 'back-mid', note: 'try inactive back' })
    h.idleAgent(s2)
    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${t1.ticket.id}/workflow`)
      expect(cur.body.phase).toBe('blocked')
      expect(String(cur.body.error)).toContain('inactive target "mid"')
    })

    // Ticket 2: hits `max_rounds: 3` (`entry#1 -> via-mid -> mid#2 -> check#3 -> back-entry` needs round 4 > 3 -> `limited`).
    const t2 = await h.acceptedTicket(feishu('3', '@bot 测试 max_rounds'))
    v = await h.api('GET', `tickets/${t2.ticket.id}/workflow`)
    const r1 = (v.body.current as { session_id: string }).session_id
    await h.runTool(r1, 'report_step', { outcome: 'via-mid', note: 'go mid' })
    h.idleAgent(r1)
    await vi.waitFor(async () => {
      const cur = (await h.api('GET', `tickets/${t2.ticket.id}/workflow`)).body.current as { step: string; session_id: string | null } | null
      expect(cur?.step).toBe('mid')
      expect(cur?.session_id).toBeTruthy()
    })
    v = await h.api('GET', `tickets/${t2.ticket.id}/workflow`)
    const r2 = (v.body.current as { session_id: string }).session_id
    await h.runTool(r2, 'report_step', { note: 'mid ok' })
    h.idleAgent(r2)
    await vi.waitFor(async () => {
      const cur = (await h.api('GET', `tickets/${t2.ticket.id}/workflow`)).body.current as { step: string; session_id: string | null } | null
      expect(cur?.step).toBe('check')
      expect(cur?.session_id).toBeTruthy()
    })
    v = await h.api('GET', `tickets/${t2.ticket.id}/workflow`)
    const r3 = (v.body.current as { session_id: string }).session_id
    await h.runTool(r3, 'report_step', { outcome: 'back-entry', note: 'exhaust rounds' })
    h.idleAgent(r3)
    await vi.waitFor(async () => {
      const cur = await h.api('GET', `tickets/${t2.ticket.id}/workflow`)
      expect(cur.body.phase).toBe('limited')
      expect(String(cur.body.error)).toContain('max_rounds')
    })

    // Ticket 3: bound PR (`follows`) stays open when workflow finishes `done` (`ready` report), then ends `merged` when PR closes, without overwriting `phase='done'`.
    const t3 = await h.acceptedTicket(feishu('4', '@bot 带PR完成'))
    h.runtime.engine.bindThread(t3.ticket.id, { source: 'github', id: '99' }, true)
    v = await h.api('GET', `tickets/${t3.ticket.id}/workflow`)
    const p1 = (v.body.current as { session_id: string }).session_id
    await h.runTool(p1, 'report_step', { outcome: 'direct', note: 'go check' })
    h.idleAgent(p1)
    await vi.waitFor(async () => {
      const cur = (await h.api('GET', `tickets/${t3.ticket.id}/workflow`)).body.current as { step: string; session_id: string | null } | null
      expect(cur?.step).toBe('check')
      expect(cur?.session_id).toBeTruthy()
    })
    v = await h.api('GET', `tickets/${t3.ticket.id}/workflow`)
    const p2 = (v.body.current as { session_id: string }).session_id
    await h.runTool(p2, 'report_step', { outcome: 'ok', note: 'PR ready for merge' })
    h.idleAgent(p2)
    await vi.waitFor(async () => expect((await h.api('GET', `tickets/${t3.ticket.id}/workflow`)).body.phase).toBe('done'))
    // Ticket remains live with `ready` report while its bound PR is still open!
    expect(liveTicket(h.runtime.store.tickets.get(t3.ticket.id)!)).toBe(true)
    expect(h.runtime.store.tickets.get(t3.ticket.id)!.assignments.at(-1)?.report?.state).toBe('ready')
    // Closing the PR ends the ticket `merged` (calling `stop`), which MUST NOT overwrite `phase='done'` to `'aborted'`!
    h.runtime.engine.threadClosed({ source: 'github', id: '99' }, 'merged', new Date().toISOString())
    expect(h.runtime.store.tickets.get(t3.ticket.id)!.ended?.outcome).toBe('merged')
    expect((await h.api('GET', `tickets/${t3.ticket.id}/workflow`)).body.phase).toBe('done')

    // Phase 3 serial regression: every serial batch wrote and closed a `workflow_batches` journal row (`git.kind === 'none'`).
    const t3Assign = latestAssignment(h.runtime.store.tickets.get(t3.ticket.id)!)!.id
    const t3Batches = h.runtime.store.workflows.batches(t3Assign)
    expect(t3Batches).toHaveLength(2)
    expect(t3Batches.every(b => b.checkpoint.git.kind === 'none' && b.resolution === 'applied' && !b.cleanupPending)).toBe(true)
  })

  it('backfills legacy v12 live single-turn runs without workflow_batches rows on startup resume()', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'wf-v12-backfill-'))
    dirs.push(dir)
    const wfConfig = [{
      id: 'v12-serial',
      source: 'feishu',
      cap: 'read-only',
      candidates: CANDIDATES,
      yaml: SELF_LOOP_YAML,
    }]
    const h1 = await startRuntime({ directory: dir, keepDirectory: true, approveCatalog: true, workflows: wfConfig })
    const { ticket } = await h1.acceptedTicket(feishu('1', '@bot v12 回填测试'))
    await vi.waitFor(async () => {
      expect(((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body.current as { session_id: string | null } | null)?.session_id).toBeTruthy()
    })
    const v = await h1.api('GET', `tickets/${ticket.id}/workflow`)
    const assignId = String(v.body.assignment_id)
    const sid = (v.body.current as { session_id: string }).session_id
    // Submit output, then stop cleanly before deleting `workflow_batches` to simulate a migrated v12 `submitted` row.
    await h1.api('POST', 'executor/pause', { paused: true })
    expect(await h1.runTool(sid, 'report_step', { outcome: '完成', note: 'v12 work done' })).toEqual({ accepted: true })
    await h1.stop()

    // Delete `workflow_batches` rows so the DB looks exactly like a freshly migrated schema 12 -> 13 live single-turn run!
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    store.db.prepare('DELETE FROM workflow_batches WHERE assignment_id = ?').run(assignId)
    expect(store.workflows.activeBatch(assignId)).toBeUndefined()
    // Single-turn non-managed v12 run is still readable by `get()` without throwing WorkflowCorruptError!
    expect(store.workflows.get(assignId)?.phase).toBe('submitted')
    store.close()

    // Reopen Runtime -> resume() backfills the batch journal row and settles the submitted v12 turn to `done`!
    const h2 = await startRuntime({ directory: dir, workflows: wfConfig })
    hosts.push(h2)
    await h2.api('POST', 'executor/pause', { paused: false })
    await vi.waitFor(async () => {
      expect((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done')
    })
    const batches = h2.runtime.store.workflows.batches(assignId)
    expect(batches).toHaveLength(1)
    expect(batches[0]).toMatchObject({ firstRound: 1, resolution: 'applied', cleanupPending: false })
  })
})

describe('Approval enforcement in passive workflow starts', () => {
  const config = { ...INPUT_DRAFT, id: 'wake-wf', source: 'feishu' }
  const catalogRow = async (h: Host) => ((await h.api('GET', 'workflows')).body.items as Summary[])[0]!
  const revoke = async (h: Host, row: Summary) => {
    expect(await h.api('POST', `workflows/${row.key}/revoke`, { revision: row.revision, version: row.version })).toMatchObject({ status: 200 })
  }
  const complete = async (h: Host, id: string) => {
    const path = `tickets/${id}/workflow`
    const { body } = await h.api('GET', path)
    expect(await h.api('POST', path, {
      assignment_id: body.assignment_id, revision: body.revision, step: 'ask', round: 1, action: 'input', value: 'yes',
    })).toMatchObject({ status: 200 })
    await h.runtime.idle()
    expect(h.runtime.store.tickets.get(id)?.ended?.outcome).toBe('completed')
  }
  const follow = (id: string, root = '1') => feishu(id, '补充日志', { mentions: [], root_id: `om_${root}` })

  it('keeps the wake trigger and input, and reports exactly once after restarting before drive', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'wf-blocked-restart-'))
    dirs.push(directory)
    const h = await startRuntime({ directory, keepDirectory: true, workflows: [config], approveCatalog: true })
    let id: string, assignmentId: string
    const next = follow('2')
    try {
      const { ticket } = await h.acceptedTicket(feishu('1', '@bot 修复回归'))
      id = ticket.id
      await complete(h, id)
      await revoke(h, await catalogRow(h))

      // Stop dispatch, not Engine writes: simulate process loss immediately after the receive transaction commits.
      await h.runtime.effects.drain()
      const prepare = vi.spyOn(h.runtime.executor, 'prepareDirectory')
      expect(h.runtime.receive(next)).toBe('stored')
      const { store } = h.runtime
      const current = store.tickets.get(id)!
      const assignment = latestAssignment(current)!
      assignmentId = assignment.id
      expect(current.ended).toBeUndefined()
      expect(assignment).toMatchObject({ state: 'pending' })
      expect(assignment.report).toBeUndefined()
      expect(store.triggers.get(next.id)?.text).toBe(next.text)
      expect(store.triggers.disposition(next.id)?.fanout).toContain(id)
      const received = current.inputs.find(input => input.kind === 'trigger' && input.triggerId === next.id)!
      expect(current.undelivered).toContain(received.id)
      expect(store.workflows.get(assignmentId)).toMatchObject({ phase: 'blocked', revision: 0, deadline: null,
        state: { status: { kind: 'aborted' }, rounds: 0, batch: [], received: [] } })
      expect(store.workflows.batches(assignmentId)).toEqual([])
      expect(store.workflows.attempts(assignmentId)).toEqual([])
      expect(h.runtime.effects.pending('workflow', assignmentId)).toBe(true)
      expect(h.runtime.effects.pending('launch')).toBe(false)
      expect(prepare).not.toHaveBeenCalled()
    } finally { await h.stop() }

    const reopened = await startRuntime({ directory, keepDirectory: true })
    hosts.push(reopened)
    const { store, engine } = reopened.runtime
    await reopened.runtime.idle()
    const snapshot = store.tickets.get(id!)!
    expect(latestAssignment(snapshot)).toMatchObject({ id: assignmentId!, state: 'pending', report: { state: 'blocked', summary: expect.stringContaining('revoked') } })
    expect(store.workflows.batches(assignmentId!)).toEqual([])
    expect(reopened.runtime.effects.pending('workflow', assignmentId!)).toBe(false)
    expect(reopened.runtime.executor.activeCount()).toBe(0)
    expect([...reopened.agents.keys()].filter(key => key.startsWith('wf-') || key.startsWith('worker-'))).toEqual([])
    const report = vi.spyOn(engine, 'report')
    reopened.runtime.effects.enqueue('workflow', assignmentId!, { ticketId: id!, assignmentId: assignmentId! })
    expect(reopened.runtime.receive(next)).toBe('duplicate')
    await reopened.runtime.idle()
    expect(report).not.toHaveBeenCalled()
    expect(store.tickets.get(id!)).toEqual(snapshot)

    const restored = await catalogRow(reopened)
    expect(await reopened.api('POST', `workflows/${restored.key}/approve`, approvalOf(restored))).toMatchObject({ status: 200 })
    expect(await reopened.api('POST', `tickets/${id!}/retry`)).toMatchObject({ status: 200 })
    await reopened.runtime.idle()
    const replacement = latestAssignment(store.tickets.get(id!)!)!
    expect(replacement.id).not.toBe(assignmentId!)
    report.mockClear()
    reopened.runtime.effects.enqueue('workflow', assignmentId!, { ticketId: id!, assignmentId: assignmentId! })
    await reopened.runtime.idle()
    expect(report).not.toHaveBeenCalled()
    expect(latestAssignment(store.tickets.get(id!)!)).toEqual(replacement)
  })

  it.each(['addInput', 'resume'] as const)('blocks a pending binding with no Run during %s without fabricating a batch', async entrance => {
    const directory = mkdtempSync(join(tmpdir(), 'wf-unstarted-'))
    dirs.push(directory)
    const h = await startRuntime({ directory, keepDirectory: true, workflows: [config], approveCatalog: true })
    hosts.push(h)
    // Model a persisted pending assignment whose start callback did not yet create rows.
    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 修复'))
    const { store } = h.runtime
    const row = await catalogRow(h)
    const current = store.tickets.get(ticket.id)!
    const assignment = latestAssignment(current)!
    await h.runtime.effects.drain()
    store.atomic(() => {
      for (const table of ['workflow_batches', 'workflow_steps', 'workflow_runs']) {
        store.db.prepare(`DELETE FROM ${table} WHERE assignment_id = ?`).run(assignment.id)
      }
      assignment.state = 'pending'
      delete assignment.report
      delete current.attention
      store.tickets.save(current)
      store.db.prepare("UPDATE workflow_versions SET yaml = yaml || '# drift' WHERE key = ?").run(row.key)
    })
    const next = follow('2')
    const assignmentId = assignment.id
    if (entrance === 'addInput') {
      expect(h.runtime.receive(next)).toBe('stored')
      expect(store.triggers.disposition(next.id)?.fanout).toContain(ticket.id)
      expect(store.tickets.get(ticket.id)?.inputs).toContainEqual(expect.objectContaining({ triggerId: next.id }))
      expect(store.workflows.get(assignmentId)).toMatchObject({ phase: 'blocked', error: expect.stringContaining('hash mismatch') })
    } else {
      await h.stop()
      hosts.pop()
      const reopened = await startRuntime({ directory, keepDirectory: true })
      hosts.push(reopened)
      await reopened.runtime.idle()
      expect(reopened.runtime.store.workflows.get(assignmentId)).toMatchObject({ phase: 'blocked', error: expect.stringContaining('hash mismatch') })
      expect(latestAssignment(reopened.runtime.store.tickets.get(ticket.id)!)?.report).toMatchObject({ state: 'blocked' })
      expect(reopened.runtime.store.workflows.batches(assignmentId)).toEqual([])
      expect(reopened.runtime.store.workflows.attempts(assignmentId)).toEqual([])
      expect(reopened.runtime.executor.activeCount()).toBe(0)
    }
  })

  it('keeps evaluating after an unauthorized passive wake during a pause backlog scan', async () => {
    const h = await startRuntime({ workflows: [config], approveCatalog: true })
    hosts.push(h)
    const first = await h.acceptedTicket(feishu('1', '@bot 任务一'))
    const row = await catalogRow(h)
    expect(await h.api('PUT', `workflows/${row.key}`, { ...INPUT_DRAFT, revision: row.revision, yaml: INPUT_DRAFT.yaml + '# V2' }))
      .toMatchObject({ status: 200 })
    const v2 = await catalogRow(h)
    expect(await h.api('POST', `workflows/${row.key}/approve`, approvalOf(v2))).toMatchObject({ status: 200 })
    const second = await h.acceptedTicket(feishu('2', '@bot 任务二'))
    await complete(h, first.ticket.id)
    await complete(h, second.ticket.id)
    const current = await catalogRow(h)
    await revoke(h, { ...current, version: 1 })

    const { engine, store } = h.runtime
    store.saveSettings({ ...store.settings(), paused: true })
    // SQLite scans newest first. Queue a new Eval and two ended tickets, invalid first in scan order.
    const bad = follow('4', '1'), good = follow('3', '2'), candidate = feishu('5', '@bot 需要新评估')
    expect(h.runtime.receive(bad)).toBe('stored')
    expect(h.runtime.receive(good)).toBe('stored')
    expect(h.runtime.receive(candidate)).toBe('stored')
    expect(store.tickets.get(first.ticket.id)?.ended).toBeDefined()
    // Force the failing row first in the actual store scan order, without manipulating business state.
    const old = store.tickets.get(first.ticket.id)!
    store.db.prepare('UPDATE ticket SET rowid = (SELECT max(rowid) + 1 FROM ticket) WHERE id = ?').run(old.id)
    store.saveSettings({ ...store.settings(), paused: false })
    engine.evaluateDue()
    expect(store.tickets.get(first.ticket.id)?.ended).toBeUndefined()
    expect(store.tickets.get(second.ticket.id)?.ended).toBeUndefined()
    expect(engine.candidate(candidate.id)).toBeDefined()
    engine.evaluateDue()
    expect(store.tickets.get(first.ticket.id)?.assignments).toHaveLength(2)
    expect(store.tickets.get(second.ticket.id)?.assignments).toHaveLength(2)
    await h.runtime.idle()
    expect((await h.api('GET', `tickets/${first.ticket.id}/workflow`)).body.phase).toBe('blocked')
    expect((await h.api('GET', `tickets/${second.ticket.id}/workflow`)).body.phase).toBe('input')
  })
})
