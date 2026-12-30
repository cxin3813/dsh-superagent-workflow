// @vitest-environment jsdom
/**
 * Cross-layer end-to-end integration test: real React `<App>` panel bridged directly to a real `Runtime`
 * (`registerHttp`, `WorkflowLibrary`, `WorkflowExecutor`, SQLite v14, and real Git worktree lanes).
 */
import { execFileSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, expect, it, vi } from 'vitest'
import type { WorkflowLibraryCode as BackendCode } from '../src/executor/workflow/approval.ts'
import { WORKFLOW_LIBRARY_CODES, type WorkflowLibraryCode as ClientCode, type WorkflowView } from '../src/client/api.ts'
import { App } from '../src/client/app.tsx'
import { usePageForm } from '../src/client/deployment.tsx'
import { en, zh } from '../src/client/locales.ts'
import type { Trigger } from '../src/core/index.ts'
import { gitEnv } from './fixtures/git.ts'
import { feishu, startRuntime, type Host } from './fixtures/host.ts'
import { all, at, field, find, tab, text, translator } from './fixtures/panel.tsx'

declare global { var IS_REACT_ACT_ENVIRONMENT: boolean }
globalThis.IS_REACT_ACT_ENVIRONMENT = true

// Compile-time bidirectional equality check between backend and client workflow error codes.
type AssertEqual<A, B> = [A] extends [B] ? ([B] extends [A] ? true : never) : never
const _codesMatch: AssertEqual<BackendCode, ClientCode> = true

const hosts: Host[] = []
const tempDirs: string[] = []
let root: Root | undefined
let container: HTMLElement | undefined

afterEach(async () => {
  act(() => { root?.unmount() })
  root = undefined
  container?.remove()
  container = undefined
  vi.unstubAllGlobals()
  sessionStorage.clear()
  while (hosts.length) await hosts.pop()!.stop()
  while (tempDirs.length) rmSync(tempDirs.pop()!, { recursive: true, force: true })
  vi.restoreAllMocks()
})

function git(cwd: string, ...args: string[]): string {
  return execFileSync('git', [
    '-c', 'user.name=Test User',
    '-c', 'user.email=test@example.com',
    '-c', 'commit.gpgSign=false',
    '-c', 'core.hooksPath=/dev/null',
    ...args,
  ], {
    cwd,
    env: gitEnv({ GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' }),
    encoding: 'utf8',
  }).trim()
}

function writeRel(rootDir: string, rel: string, content: string): void {
  const full = join(rootDir, rel)
  mkdirSync(dirname(full), { recursive: true })
  writeFileSync(full, content, 'utf8')
}

const PARALLEL_YAML = `format: 2
name: 并行审批流
description: 入口后并行人工输入与可打回评审并发布 Git 提交
limits:
  parallel: 2
  send_back: 2
steps:
  - id: entry
    name: 准备
    mode: auto
    output: note
    prompt: 准备工作区
    next: [rev, ask]
  - id: rev
    name: 改动评审
    mode: review
    output: note
    prompt: 修改 src/feature.ts 并提交评审
    options:
      permission: accept-edits
      allowed_paths:
        - src/**
    branches:
      - label: ok
        end: done
      - label: rework
        to: rev
  - id: ask
    name: 环境确认
    mode: input
    prompt: 确认目标环境
    input:
      choices: [staging, prod]
    next: done
`

const githubTrigger: Trigger = {
  id: 'github:issue-99',
  source: 'github',
  threads: [{ source: 'github', id: '99' }],
  actor: { source: 'github', id: 'alice' },
  human: true,
  addressed: 'mention',
  at: '2026-09-09T00:00:99.000Z'.replace('99.000Z', '59.000Z'),
  text: '@agent-bot ordinary github task',
  channel: { source: 'github', thread: 'github:99', address: { number: '99' } },
  meta: { number: 99, kind: 'issue' },
}

it('executes full end-to-end flow across panel, WorkflowLibrary, parallel review/input, stale 409, send_back, Git publish, revoke, and ordinary fallback', async () => {
  expect(_codesMatch).toBe(true)
  expect(WORKFLOW_LIBRARY_CODES).toHaveLength(12)

  // 1. Set up real origin Git repo and real Runtime with worktree prepare command.
  const base = mkdtempSync(join(tmpdir(), 'wf-e2e-git-'))
  tempDirs.push(base)
  const originRepo = join(base, 'origin')
  mkdirSync(originRepo, { recursive: true })
  git(originRepo, 'init', '-b', 'main')
  writeRel(originRepo, 'src/feature.ts', 'export const feature = "v0"\n')
  git(originRepo, 'add', '-A')
  git(originRepo, 'commit', '-m', 'init')
  const prepareCmd = `git -C ${JSON.stringify(originRepo)} worktree add -b "ticket/$DSH_SUPERAGENT_NAME" "$DSH_SUPERAGENT_DIR" main`

  const h = await startRuntime({
    realGit: true,
    seed: store => {
      const s = store.settings()
      store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: prepareCmd } })
    },
  })
  hosts.push(h)

  // Bridge global fetch directly to real registerHttp (`h.api`), tracking in-flight requests for clean settling.
  let pending = 0
  vi.stubGlobal('fetch', vi.fn(async (url: string, init?: RequestInit) => {
    pending++
    try {
      const address = new URL(url, 'http://127.0.0.1:3082')
      const path = `${address.pathname.replace('/orchestrator/api/', '')}${address.search}`
      const method = init?.method ?? 'GET'
      const body: unknown = init?.body ? JSON.parse(String(init.body)) : undefined
      const headers: Record<string, string | undefined> = {}
      if (init?.headers && typeof init.headers === 'object' && !Array.isArray(init.headers)) {
        for (const [k, v] of Object.entries(init.headers as Record<string, string>)) headers[k.toLowerCase()] = v
      }
      const res = await h.api(method, path, body, headers)
      return new Response(JSON.stringify(res.body), { status: res.status, headers: { 'content-type': 'application/json' } })
    } finally {
      pending--
    }
  }))

  const settle = async () => {
    await vi.waitFor(async () => {
      await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)) })
      expect(pending).toBe(0)
    })
    await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)) })
  }
  const click = async (target: string | HTMLElement) => {
    const el = typeof target === 'string' ? find(target) : target
    await act(async () => { el.click() })
    await settle()
  }
  const type = async (el: HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement, value: string) => {
    const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype
      : el instanceof HTMLSelectElement ? HTMLSelectElement.prototype : HTMLInputElement.prototype
    await act(async () => {
      Object.getOwnPropertyDescriptor(proto, 'value')!.set!.call(el, value)
      el.dispatchEvent(new Event(el instanceof HTMLSelectElement ? 'change' : 'input', { bubbles: true }))
    })
    await settle()
  }
  function Panel({ dictionary }: { dictionary: Record<string, string> }) {
    return <App t={translator(dictionary)} openSession={async () => {}} deploymentForm={usePageForm(undefined)} />
  }
  const mountApp = async (dictionary: Record<string, string> = zh) => {
    act(() => { root?.unmount() })
    container?.remove()
    container = document.createElement('div')
    document.body.append(container)
    root = createRoot(container)
    await act(async () => { root!.render(<Panel dictionary={dictionary} />) })
    await settle()
  }

  // 2. Panel: Create -> Validate -> Save v1 -> Edit & Save v2 -> Approve v2 -> Bind feishu.
  await mountApp(zh)
  await click(tab(zh['tab.workflows']))
  expect(text()).toContain(zh['workflow.empty'])

  await click(all('button').find(btn => btn.textContent?.trim() === zh['workflow.new'])!)
  await type(field<HTMLInputElement>(zh['workflow.id']), 'e2e-parallel')
  await type(field<HTMLTextAreaElement>(zh['workflow.yaml']), PARALLEL_YAML)
  await click(find(zh['workflow.cap.accept-edits'], '[role="tab"]'))
  await type(field<HTMLInputElement>(zh['workflow.candidateProvider']), 'p')
  await type(field<HTMLInputElement>(zh['workflow.candidateModel']), 'm')

  await click(zh['workflow.validate'])
  expect(text()).toContain(zh['workflow.checkedTitle'])

  await click(zh['workflow.createAction'])
  expect(text()).toContain('并行审批流')
  expect(text()).toContain('v1')
  expect(text()).toContain(zh['workflow.status.pending'])

  // Edit YAML to create v2 (revision 2) before approving.
  await type(field<HTMLTextAreaElement>(zh['workflow.yaml']), `${PARALLEL_YAML}# v2\n`)
  await click(zh['workflow.saveAction'])
  expect(text()).toContain('v2')
  expect(text()).toContain('r2')

  // Approve v2 via frozen modal -> revision 3.
  await click(zh['workflow.approve'])
  await click(find(zh.confirm))
  expect(text()).toContain(zh['workflow.status.approved'])

  // Bind source `feishu` -> revision 4.
  await type(field<HTMLSelectElement>(zh['workflow.source']), 'feishu')
  await click(zh['workflow.bind'])
  expect(h.runtime.workflowLibrary.list().items[0]).toMatchObject({ id: 'e2e-parallel', version: 2, revision: 4, source: 'feishu', status: 'approved' })

  // 3. Accept a real Feishu ticket and advance `entry` -> parallel `[rev, ask]`.
  const req1 = feishu('1', '@bot 实现并行功能')
  h.runtime.receive(req1)
  await h.runtime.idle()
  const accepted = await h.route({
    trigger_id: req1.id, kind: 'accept', title: '并行工单', worktree_name: 'parallel-feat', acknowledgement: '收到。',
  })
  const ticketId = (accepted.ticket as { ticket_id: string }).ticket_id
  await h.runtime.idle()

  const viewOf = async () => (await h.api('GET', `tickets/${ticketId}/workflow`)).body as unknown as WorkflowView
  await vi.waitFor(async () => expect((await viewOf()).batch[0]?.session_id).toMatch(/^wf-/))
  const entrySession = (await viewOf()).batch[0]!.session_id!
  expect(await h.runTool(entrySession, 'report_step', { note: 'ready' })).toMatchObject({ accepted: true })
  h.idleAgent(entrySession)
  await h.runtime.idle()

  // Parallel batch `[rev, ask]` started; `rev` writes inside `src/**` in its isolated lane and submits report.
  await vi.waitFor(async () => {
    const view = await viewOf()
    expect(view.batch.map(turn => turn.step)).toEqual(['rev', 'ask'])
    expect(view.batch[0]!.session_id).toMatch(/^wf-/)
  })
  const revView1 = await viewOf()
  const revSession1 = revView1.batch[0]!.session_id!
  const lane1 = h.sessionCwds.get(revSession1)!
  writeRel(lane1, 'src/feature.ts', 'export const feature = "v1"\n')
  expect(await h.runTool(revSession1, 'report_step', { outcome: 'ok', note: 'first patch' })).toMatchObject({ accepted: true })
  h.idleAgent(revSession1)
  await h.runtime.idle()
  await vi.waitFor(async () => {
    const view = await viewOf()
    expect(view.batch.map(turn => `${turn.step}:${turn.phase}`)).toEqual(['rev:review', 'ask:input'])
  })

  // 4. Open Ticket page in the real panel; test stale revision 409 -> reload -> send_back -> new round -> approve -> Git publish!
  at({ page: 'execution', id: ticketId })
  await mountApp(zh)
  expect(text()).toContain('e2e-parallel')
  expect(text()).toContain('first patch')

  const revComment = field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`)
  await type(revComment, '请补充边界检查')

  // Simulate another window submitting `ask` directly via API so real revision increments before panel sends `rev`.
  const beforeBump = await viewOf()
  const askRes = await h.api('POST', `tickets/${ticketId}/workflow`, {
    assignment_id: beforeBump.assignment_id,
    step: 'ask',
    round: beforeBump.batch[1]!.round,
    revision: beforeBump.revision,
    action: 'input',
    value: 'prod',
  })
  expect(askRes.status).toBe(200)
  await h.runtime.idle()

  // Clicking Send back in the panel uses stale revision -> REAL 409 -> reloads revision, keeps draft comment, does NOT auto-retry!
  await click(zh['workflow.sendBack'])
  expect(text()).toContain(zh['workflow.staleTurn'])
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('请补充边界检查')

  // Manual retry sends `send_back` with reloaded revision -> real WorkflowExecutor routes `rev` to a new round!
  await click(zh['workflow.sendBack'])
  await h.runtime.idle()
  await vi.waitFor(async () => {
    const view = await viewOf()
    expect(view.batch).toHaveLength(1)
    expect(view.batch[0]!.step).toBe('rev')
    expect(view.batch[0]!.round).toBeGreaterThan(beforeBump.batch[0]!.round)
    expect(view.batch[0]!.session_id).toMatch(/^wf-/)
  })

  // Second round worker writes final code in its new Git lane, reports, and goes idle -> panel reloads new round with empty comment!
  const revView2 = await viewOf()
  const revSession2 = revView2.batch[0]!.session_id!
  writeRel(h.sessionCwds.get(revSession2)!, 'src/feature.ts', 'export const feature = "v2"\n')
  expect(await h.runTool(revSession2, 'report_step', { outcome: 'ok', note: 'second patch with edge check' })).toMatchObject({ accepted: true })
  h.idleAgent(revSession2)
  await h.runtime.idle()
  await vi.waitFor(async () => expect((await viewOf()).phase).toBe('review'))

  await mountApp(en)
  expect(text()).toContain('second patch with edge check')
  expect(field<HTMLTextAreaElement>(`rev · ${en['workflow.comment']}`).value).toBe('')

  // Approve step in panel (English UI) -> settles batch, audits, trial-integrates, and publishes Git commit to ticket checkout!
  await click(en['workflow.pass'])
  await h.runtime.idle()
  await vi.waitFor(async () => expect((await viewOf()).phase).toBe('done'))

  const ticket = h.runtime.store.tickets.get(ticketId)!
  expect(ticket.ended?.outcome).toBe('completed')
  expect(readFileSync(join(ticket.execution!.directory, 'src/feature.ts'), 'utf8')).toBe('export const feature = "v2"\n')

  // 5. Revoke v2 in panel -> second Feishu ticket is refused & rolled back, while unbound GitHub ticket runs as ordinary worker!
  await click(tab(en['tab.workflows']))
  await click('并行审批流')
  await click(en['workflow.revoke'])
  await click(find(en.confirm))
  expect(text()).toContain(en['workflow.status.revoked'])
  expect(text()).toContain(en['workflow.sourceCannotAccept'])

  const req2 = feishu('2', '@bot 第二张飞书票')
  h.runtime.receive(req2)
  h.runtime.receive(githubTrigger)
  await h.runtime.idle()
  const routed = await h.runTool(h.runtime.masterId, 'orchestrator_route', {
    decisions: [
      { trigger_id: req2.id, kind: 'accept', title: '应被拒绝', worktree_name: 'blocked-wf', acknowledgement: '收到。' },
      { trigger_id: githubTrigger.id, kind: 'accept', title: '普通 GitHub 工单', worktree_name: 'gh-ordinary', acknowledgement: '收到。' },
    ],
  }) as { results: { refused?: string; ticket?: { ticket_id: string } }[] }
  expect(routed.results[0]?.refused).toMatch(/e2e-parallel.*v2.*revoked/)
  expect(routed.results[0]?.refused).not.toContain('retry this item')
  const ghTicketId = routed.results[1]?.ticket?.ticket_id
  expect(ghTicketId).toBeTruthy()
  expect(h.runtime.store.workflows.isBound(ghTicketId!)).toBe(false)
  await vi.waitFor(() => expect(h.agents.has(`worker-${ghTicketId}`)).toBe(true))
}, 30_000)
