// @vitest-environment jsdom
// Ticket detail workflow section: first-packet loading, business vs unreachable 404, channel answer link visibility, parallel batch forms, 409 conflicts, and safe HTML rendering.
import { act } from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import type { WorkflowView } from '../src/client/api.ts'
import { en, zh } from '../src/client/locales.ts'
import { usePanel, mount, remount, settle, all, click, find, type, text, field, at } from './fixtures/panel.tsx'
import { server, threadSummary } from './fixtures/panel-server.ts'

usePanel()

interface StubReq {
  method: string
  path: string
  body?: unknown
}

let restoreFetch: (() => void) | undefined
afterEach(() => {
  restoreFetch?.()
  restoreFetch = undefined
})

/** Temporary ticket-workflow fetch interceptor for Phase 4 frontend-only verification; delegates all other paths to the shared panel server. */
function interceptTicketWorkflow(handler: (req: StubReq) => Promise<Response> | Response) {
  const original = globalThis.fetch
  const requests: StubReq[] = []
  vi.stubGlobal('fetch', vi.fn(async (url: string, init?: RequestInit): Promise<Response> => {
    const address = new URL(url, 'http://127.0.0.1:3082')
    const path = address.pathname.replace('/orchestrator/api/', '')
    if (/^tickets\/[^/]+\/workflow$/.test(path)) {
      const method = init?.method ?? 'GET'
      const body: unknown = init?.body ? JSON.parse(String(init.body)) : undefined
      const record: StubReq = { method, path: decodeURIComponent(path), ...body === undefined ? {} : { body } }
      requests.push(record)
      return handler(record)
    }
    return original(url, init)
  }))
  restoreFetch = () => { vi.stubGlobal('fetch', original) }
  return requests
}

function attentionTicket(source: 'feishu' | 'github' = 'feishu') {
  const t1 = server.ticketDetails.t1!
  const channels = source === 'github'
    ? [{ source: 'github', url: 'https://github.com/acme/widgets/issues/42', label: { zh: 'GitHub #42', en: 'GitHub #42' } }]
    : t1.channels
  server.ticketDetails.t1 = {
    ...t1,
    stage: 'person',
    action: 'answer',
    attention: { id: 'q1', question: '请确认方案' },
    threads: [{ ...threadSummary({ key: 'github:42', source: 'github', title: '#42 Fix login' }), url: 'https://github.com/acme/widgets/pull/42' }],
    channels,
  }
}

function mixedView(overrides: Partial<WorkflowView> = {}): WorkflowView {
  return {
    workflow_id: 'wf-review',
    assignment_id: 'a1',
    revision: 8,
    phase: 'executing',
    error: null,
    lastOutput: { outcome: 'drafted', note: 'Previous summary', document: 'Previous **doc** content' },
    current: {
      step: 'rev', round: 2, prompt: 'Review the patch', choices: [], required: true,
      outcomes: ['ship', 'reject'], back: ['rework'],
      output: { outcome: 'ship', note: 'Looks ready', document: 'Patch diff details' },
      session_id: 'wf-sess-rev',
    },
    batch: [
      {
        step: 'build', round: 1, phase: 'executing', prompt: 'Running checks', choices: [], required: true,
        outcomes: [], back: [], output: null, session_id: null,
      },
      {
        step: 'rev', round: 2, phase: 'review', prompt: 'Review the patch', choices: [], required: true,
        outcomes: ['ship', 'reject'], back: ['rework'],
        output: { outcome: 'ship', note: 'Looks ready', document: 'Patch diff details' },
        session_id: 'wf-sess-rev',
      },
      {
        step: 'ask', round: 3, phase: 'input', prompt: 'Pick target env', choices: ['staging', 'prod'], required: false,
        outcomes: ['deploy_a', 'deploy_b'], back: [], output: null, session_id: null,
      },
      {
        step: 'lint', round: 4, phase: 'ready', prompt: 'Lint passed', choices: [], required: true,
        outcomes: [], back: [], output: { note: '0 warnings' }, session_id: 'wf-sess-lint',
      },
    ],
    ...overrides,
  }
}

it('shows no empty workflow Section while first packet is delayed, restores ordinary ticket on business 404, and flags unreachable empty 404', async () => {
  attentionTicket('feishu')
  let release: ((res: Response) => void) | undefined
  interceptTicketWorkflow(() => new Promise<Response>(resolve => { release = resolve }))

  at({ page: 'execution', id: 't1' })
  await mount(zh)

  // Before first packet arrives: NO workflow section, lightweight loading hint only, and channel answer link is hidden.
  expect(all('.dt-section-title .dt-section-name').map(el => el.textContent)).toEqual(['授权详情', '未送达的输入', '订阅的线程'])
  expect(text()).toContain(zh['workflow.loading'])
  expect(all('.dt-banner a')).toEqual([])

  // Resolve with business 404 -> ordinary ticket sections and channel answer link restored.
  await act(async () => { release!(Response.json({ error: 'Workflow ticket not found' }, { status: 404 })) })
  await settle()
  expect(text()).not.toContain(zh['workflow.loading'])
  expect(all('.dt-section-title .dt-section-name').map(el => el.textContent)).toEqual(['授权详情', '未送达的输入', '订阅的线程'])
  expect(all('.dt-banner a').map(a => a.textContent)).toEqual(['去飞书回答'])

  // Restart empty-body 404 (unreachable) on a fresh mount -> NOT treated as ordinary ticket!
  interceptTicketWorkflow(() => new Response(null, { status: 404 }))
  at({ page: 'execution', id: 't1' })
  await remount(zh)
  expect(text()).toContain(zh.hostNotRunning)
  expect(find(zh['workflow.reload'])).toBeTruthy()
})

it('hides Feishu and GitHub channel answer links during active human turns, preserves thread link, omits empty session links, and restores answer link once human turns clear', async () => {
  let first = true
  for (const source of ['feishu', 'github'] as const) {
    attentionTicket(source)
    let currentView = mixedView()
    interceptTicketWorkflow(({ method }) => {
      if (method === 'GET') return Response.json(currentView)
      return Response.json({ accepted: true })
    })

    at({ page: 'execution', id: 't1' })
    if (first) { first = false; await mount(zh) } else { await remount(zh) }

    // Workflow section appears before MandateDetails.
    expect(all('.dt-section-title .dt-section-name').map(el => el.textContent)).toEqual(['工作流', '授权详情', '未送达的输入', '订阅的线程'])
    expect(text()).toContain('本批已就绪 1/4')
    expect(text()).toContain('Patch diff details')
    expect(text()).toContain('Previous summary')

    // Channel answer link hidden while active human turns exist, but "openThread" link in PageHead stays!
    expect(all('.dt-banner a')).toEqual([])
    expect(all('.dt-page-head a').map(a => a.textContent)).toEqual(['打开 GitHub 原文'])

    // Only turns with non-empty session_id get SessionButton (plus 1 in PageHead for ticket.sessionId => 3 total).
    const workflowSection = all('.dt-section')[0]!
    expect(workflowSection.querySelectorAll('.dt-row-actions button')).toHaveLength(2)

    // Clear human turns (only executing + ready remain) -> channel answer link restores!
    currentView = mixedView({
      phase: 'executing',
      current: null,
      batch: [currentView.batch[0]!, currentView.batch[3]!],
    })
    await remount(zh)
    expect(all('.dt-banner a').map(a => a.textContent)).toEqual([source === 'feishu' ? '去飞书回答' : '去GitHub回答'])
  }
})

it('validates optional empty input, keeps choices and outcomes independent, sends minimal approve payload, and restricts send_back to back labels with required comment', async () => {
  const view = mixedView()
  const reqs = interceptTicketWorkflow(({ method }) => {
    if (method === 'GET') return Response.json(view)
    return Response.json({ accepted: true })
  })

  at({ page: 'execution', id: 't1' })
  await mount(en)

  // Input turn `ask`: optional value (empty allowed), independent outcomes (`deploy_a`, `deploy_b`).
  // Submitting without selecting an outcome fails validation locally (no POST).
  await click(en['workflow.input'])
  expect(text()).toContain(en['workflow.outcomeRequired'])
  expect(reqs.filter(r => r.method === 'POST')).toHaveLength(0)

  // Selecting choice 'staging' does NOT auto-pick an outcome; pick outcome explicitly and submit empty value first!
  const outcomeSelect = field<HTMLSelectElement>(`ask · ${en['workflow.outcome']}`)
  await type(outcomeSelect, 'deploy_b')
  await click(en['workflow.input'])
  expect(reqs.filter(r => r.method === 'POST')[0]!.body).toEqual({
    assignment_id: 'a1', step: 'ask', round: 3, revision: 8,
    action: 'input', value: '', outcome: 'deploy_b',
  })

  // Now pick choice 'prod' and outcome 'deploy_a'.
  const prodRadio = document.querySelector<HTMLInputElement>('input[type="radio"][value="prod"]')!
  await click(prodRadio)
  await type(outcomeSelect, 'deploy_a')
  await click(en['workflow.input'])
  expect(reqs.filter(r => r.method === 'POST')[1]!.body).toEqual({
    assignment_id: 'a1', step: 'ask', round: 3, revision: 8,
    action: 'input', value: 'prod', outcome: 'deploy_a',
  })

  // Review turn `rev`: Approve sends ONLY target + action: 'approve' (no outcome, comment, value).
  await click(en['workflow.pass'])
  const approveBody = reqs.filter(r => r.method === 'POST')[2]!.body as Record<string, unknown>
  expect(approveBody).toEqual({ assignment_id: 'a1', step: 'rev', round: 2, revision: 8, action: 'approve' })
  expect(Object.keys(approveBody).sort()).toEqual(['action', 'assignment_id', 'revision', 'round', 'step'])

  // Send back: only offers `back` labels (`rework`), NOT forward outcomes (`ship`, `reject`).
  const backSelect = field<HTMLSelectElement>(`rev · ${en['workflow.outcome']}`)
  expect([...backSelect.options].map(opt => opt.value)).toEqual(['rework'])

  // Blank comment is rejected without POST.
  const commentArea = field<HTMLTextAreaElement>(`rev · ${en['workflow.comment']}`)
  await type(commentArea, '   ')
  await click(en['workflow.sendBack'])
  expect(text()).toContain(en['workflow.commentRequired'])
  expect(reqs.filter(r => r.method === 'POST')).toHaveLength(3)

  // Non-blank comment succeeds with exact payload.
  await type(commentArea, 'Add cancellation tests')
  await click(en['workflow.sendBack'])
  expect(reqs.filter(r => r.method === 'POST')[3]!.body).toEqual({
    assignment_id: 'a1', step: 'rev', round: 2, revision: 8,
    action: 'send_back', outcome: 'rework', comment: 'Add cancellation tests',
  })
})

it('preserves sibling draft across revision bumps, refuses auto-retry on 409, isolates drafts across round changes, locks terminal runs, and escapes raw HTML', async () => {
  let currentView = mixedView({
    revision: 8,
    batch: [
      {
        step: 'rev', round: 2, phase: 'review',
        prompt: '<img src=x onerror="window.__xss=1">Review <script>alert(1)</script>',
        choices: [], required: true, outcomes: ['ship'], back: ['rework'],
        output: { note: '<img src=y onerror=1>Safe note', document: '<b>not html</b>' },
        session_id: null,
      },
      {
        step: 'ask', round: 3, phase: 'input', prompt: 'Need answer', choices: [], required: true,
        outcomes: [], back: [], output: null, session_id: null,
      },
    ],
  })

  let postCount = 0
  const reqs = interceptTicketWorkflow(({ method, body }) => {
    if (method === 'GET') return Response.json(currentView)
    postCount++
    const decision = body as { step: string; revision: number; action: string }
    if (decision.step === 'ask' && decision.revision === 8) {
      // Simulate sibling `ask` finishing -> revision bumps 8 -> 10, while `rev#2` stays review.
      currentView = {
        ...currentView,
        revision: 10,
        batch: [currentView.batch[0]!, { ...currentView.batch[1]!, phase: 'ready' }],
      }
      return Response.json({ accepted: true })
    }
    if (decision.step === 'rev' && decision.revision === 10 && postCount === 2) {
      // Simulate concurrent 409 on rev#2 -> server moved to revision 11, rev#2 still active.
      currentView = { ...currentView, revision: 11 }
      return Response.json({ error: 'Stale revision', code: 'revisionConflict' }, { status: 409 })
    }
    if (decision.step === 'rev' && decision.revision === 11) {
      // Advance rev to a NEW round (#4) -> old comment MUST NOT leak into round 4!
      currentView = {
        ...currentView,
        revision: 12,
        batch: [{ ...currentView.batch[0]!, round: 4 }],
      }
      return Response.json({ accepted: true })
    }
    return Response.json({ accepted: true })
  })

  at({ page: 'execution', id: 't1' })
  await mount(zh)

  // Raw HTML in prompt/output is rendered strictly as text, never executed or inserted as DOM elements!
  expect(document.querySelectorAll('.dt-section img, .dt-section script')).toHaveLength(0)
  expect(text()).toContain('<img src=x onerror="window.__xss=1">')

  // Type draft comment in `rev#2` AND answer in `ask#3`.
  const revComment = field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`)
  const askInput = field<HTMLTextAreaElement>(`ask · ${zh['workflow.inputValue']}`)
  await type(revComment, '请补充取消测试')
  await type(askInput, 'yes')

  // Submit `ask#3` (omits outcome when outcomes is empty!) -> revision bumps to 10; `rev#2` comment stays intact!
  await click(zh['workflow.input'])
  expect(reqs.filter(r => r.method === 'POST')[0]!.body).toEqual({
    assignment_id: 'a1', step: 'ask', round: 3, revision: 8, action: 'input', value: 'yes',
  })
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('请补充取消测试')

  // Submit `rev#2` -> gets 409 conflict: reloads to revision 11, shows stale notice, does NOT auto-retry, keeps comment!
  await click(zh['workflow.sendBack'])
  expect(postCount).toBe(2)
  expect(text()).toContain(zh['workflow.staleTurn'])
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('请补充取消测试')

  // Manual retry with reloaded revision 11 -> advances rev to round 4 -> new round has EMPTY comment!
  await click(zh['workflow.sendBack'])
  expect(reqs.filter(r => r.method === 'POST')[2]!.body).toEqual({
    assignment_id: 'a1', step: 'rev', round: 2, revision: 11,
    action: 'send_back', outcome: 'rework', comment: '请补充取消测试',
  })
  expect(text()).toContain(zh['workflow.round'].replace('{round}', '4'))
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('')

  // Terminal run phase is strictly read-only even if batch still contains review/input turns.
  currentView = { ...currentView, phase: 'blocked', error: 'Approval revoked' }
  await remount(zh)
  expect(text()).toContain('Approval revoked')
  expect(all('button').some(btn => btn.textContent?.trim() === zh['workflow.pass'])).toBe(false)
  expect(all('button').some(btn => btn.textContent?.trim() === zh['workflow.sendBack'])).toBe(false)
})

it('guards against double submission until reload settles and surfaces corruptSnapshot 409 with reload', async () => {
  const view = mixedView()
  let postCalls = 0
  let releasePost: ((res: Response) => void) | undefined
  let corrupt = false

  interceptTicketWorkflow(({ method }) => {
    if (corrupt) return Response.json({ error: 'Corrupt snapshot', code: 'corruptSnapshot' }, { status: 409 })
    if (method === 'GET') return Response.json(view)
    postCalls++
    return new Promise<Response>(resolve => { releasePost = resolve })
  })

  at({ page: 'execution', id: 't1' })
  await mount(zh)

  const passBtn = find(zh['workflow.pass'])
  await act(async () => { passBtn.click(); passBtn.click() })
  expect(postCalls).toBe(1)
  expect((passBtn as HTMLButtonElement).disabled).toBe(true)

  // Resolve POST and let reload run -> if reload returns corruptSnapshot 409, poll-paused error banner appears and actions stay disabled!
  corrupt = true
  await act(async () => { releasePost!(Response.json({ accepted: true })) })
  await settle()
  expect(text()).toContain(zh['workflow.error.corruptSnapshot'])
  expect(text()).toContain(zh['workflow.pollPaused'])
  expect((find(zh['workflow.pass']) as HTMLButtonElement).disabled).toBe(true)
})
