// @vitest-environment jsdom
// Ticket detail workflow section: first-packet loading, business vs unreachable 404, channel answer link visibility, parallel batch forms, 409 conflicts, and safe HTML rendering.
import { act } from 'react'
import { expect, it } from 'vitest'
import type { WorkflowView } from '../src/client/api.ts'
import { en, zh } from '../src/client/locales.ts'
import { usePanel, mount, remount, settle, all, click, find, type, text, field, at } from './fixtures/panel.tsx'
import { server, threadSummary } from './fixtures/panel-server.ts'

usePanel()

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
  let release: (() => void) | undefined
  server.respondToWorkflow = async () => {
    await new Promise<void>(resolve => { release = resolve })
    return undefined
  }

  at({ page: 'execution', id: 't1' })
  await mount(zh)

  // Before first packet arrives: NO workflow section, lightweight loading hint only, and channel answer link is hidden.
  expect(all('.dt-section-title .dt-section-name').map(el => el.textContent)).toEqual(['授权详情', '未送达的输入', '订阅的线程'])
  expect(text()).toContain(zh['workflow.loading'])
  expect(all('.dt-banner a')).toEqual([])

  // Release so panel-server returns business 404 (no workflowViews.t1) -> ordinary ticket sections and channel answer link restored.
  await act(async () => { release!() })
  await settle()
  expect(text()).not.toContain(zh['workflow.loading'])
  expect(all('.dt-section-title .dt-section-name').map(el => el.textContent)).toEqual(['授权详情', '未送达的输入', '订阅的线程'])
  expect(all('.dt-banner a').map(a => a.textContent)).toEqual(['去飞书回答'])

  // Restart empty-body 404 (unreachable) on workflow endpoint -> NOT treated as ordinary ticket, and channel answer link stays hidden!
  server.respondToWorkflow = async () => ({ status: 404 })
  at({ page: 'execution', id: 't1' })
  await remount(zh)
  expect(text()).toContain(zh.hostNotRunning)
  expect(find(zh['workflow.reload'])).toBeTruthy()
  expect(all('.dt-banner a')).toEqual([])
})

it('keeps channel answer link hidden when first workflow GET fails with empty 404 or 500 and restores according to rule after reload', async () => {
  attentionTicket('feishu')

  // Case 1: first GET returns empty-body 404 -> answer link hidden; reload returns active human turn -> still hidden; reload returns no human turn -> restored.
  let mode: 'empty404' | 'error500' | 'human' | 'running' | 'ordinary' = 'empty404'
  server.respondToWorkflow = async req => {
    if (req.method !== 'GET') return undefined
    if (mode === 'empty404') return { status: 404 }
    if (mode === 'error500') return { status: 500, body: { error: 'Internal failure' } }
    if (mode === 'human') return { status: 200, body: mixedView() }
    if (mode === 'running') {
      const view = mixedView()
      return { status: 200, body: mixedView({ current: null, batch: [view.batch[0]!, view.batch[3]!] }) }
    }
    return undefined
  }

  at({ page: 'execution', id: 't1' })
  await mount(zh)
  expect(text()).toContain(zh.hostNotRunning)
  expect(all('.dt-banner a')).toEqual([])

  // Reload gets active human turn -> answer link remains hidden.
  mode = 'human'
  await click(find(zh['workflow.reload']))
  expect(all('.dt-banner a')).toEqual([])

  // Reload gets no active human turn -> answer link restores.
  mode = 'running'
  await remount(zh)
  expect(all('.dt-banner a').map(a => a.textContent)).toEqual(['去飞书回答'])

  // Case 2: first GET returns 500 -> answer link hidden; reload confirms ordinary ticket (business 404) -> answer link restores.
  mode = 'error500'
  at({ page: 'execution', id: 't1' })
  await remount(zh)
  expect(all('.dt-banner a')).toEqual([])
  mode = 'ordinary'
  await click(find(zh['workflow.reload']))
  expect(all('.dt-banner a').map(a => a.textContent)).toEqual(['去飞书回答'])
})

it('hides Feishu and GitHub channel answer links during active human turns, preserves thread link, omits empty session links, and restores answer link once human turns clear', async () => {
  let first = true
  for (const source of ['feishu', 'github'] as const) {
    attentionTicket(source)
    server.workflowViews.t1 = mixedView()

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

    // Only turns with non-empty session_id get SessionButton.
    const workflowSection = all('.dt-section')[0]!
    expect(workflowSection.querySelectorAll('.dt-row-actions button')).toHaveLength(2)

    // Clear human turns (only executing + ready remain) -> channel answer link restores!
    const view = server.workflowViews.t1!
    server.workflowViews.t1 = mixedView({
      phase: 'executing',
      current: null,
      batch: [view.batch[0]!, view.batch[3]!],
    })
    await remount(zh)
    expect(all('.dt-banner a').map(a => a.textContent)).toEqual([source === 'feishu' ? '去飞书回答' : '去GitHub回答'])
  }
})

it('validates optional empty input, keeps choices and outcomes independent, sends minimal approve payload, and restricts send_back to back labels with required comment', async () => {
  server.workflowViews.t1 = mixedView()

  at({ page: 'execution', id: 't1' })
  await mount(en)

  const posts = () => server.requests.filter(r => r.method === 'POST' && r.path === 'tickets/t1/workflow')

  // Input turn `ask`: optional value (empty allowed), independent outcomes (`deploy_a`, `deploy_b`).
  // Submitting without selecting an outcome fails validation locally (no POST).
  await click(en['workflow.input'])
  expect(text()).toContain(en['workflow.outcomeRequired'])
  expect(posts()).toHaveLength(0)

  // Selecting an explicit outcome and submitting empty value succeeds against real Decision schema.
  const outcomeSelect = field<HTMLSelectElement>(`ask · ${en['workflow.outcome']}`)
  await type(outcomeSelect, 'deploy_b')
  await click(en['workflow.input'])
  expect(posts()[0]!.body).toEqual({
    assignment_id: 'a1', step: 'ask', round: 3, revision: 8,
    action: 'input', value: '', outcome: 'deploy_b',
  })

  // Review turn `rev`: Send back only offers `back` labels (`rework`), NOT forward outcomes (`ship`, `reject`).
  // After `ask` settled, revision bumped to 9.
  const backSelect = field<HTMLSelectElement>(`rev · ${en['workflow.outcome']}`)
  expect([...backSelect.options].map(opt => opt.value)).toEqual(['rework'])

  // Blank comment is rejected without POST.
  const commentArea = field<HTMLTextAreaElement>(`rev · ${en['workflow.comment']}`)
  await type(commentArea, '   ')
  await click(en['workflow.sendBack'])
  expect(text()).toContain(en['workflow.commentRequired'])
  expect(posts()).toHaveLength(1)

  // Non-blank comment succeeds with exact payload at revision 9.
  await type(commentArea, 'Add cancellation tests')
  await click(en['workflow.sendBack'])
  expect(posts()[1]!.body).toEqual({
    assignment_id: 'a1', step: 'rev', round: 2, revision: 9,
    action: 'send_back', outcome: 'rework', comment: 'Add cancellation tests',
  })

  // Reset view to fresh batch to test choice selection + minimal approve payload against panel-server.
  server.workflowViews.t1 = mixedView({ revision: 12 })
  await remount(en)

  const prodRadio = document.querySelector<HTMLInputElement>('input[type="radio"][value="prod"]')!
  await click(prodRadio)
  await type(field<HTMLSelectElement>(`ask · ${en['workflow.outcome']}`), 'deploy_a')
  await click(en['workflow.input'])
  expect(posts()[2]!.body).toEqual({
    assignment_id: 'a1', step: 'ask', round: 3, revision: 12,
    action: 'input', value: 'prod', outcome: 'deploy_a',
  })

  // Review turn `rev`: Approve sends ONLY target + action: 'approve' (no outcome, comment, value) at revision 13.
  await click(en['workflow.pass'])
  const approveBody = posts()[3]!.body as Record<string, unknown>
  expect(approveBody).toEqual({ assignment_id: 'a1', step: 'rev', round: 2, revision: 13, action: 'approve' })
  expect(Object.keys(approveBody).sort()).toEqual(['action', 'assignment_id', 'revision', 'round', 'step'])
})

it('preserves sibling draft across revision bumps, refuses auto-retry on 409, isolates drafts across round changes, locks terminal runs, and escapes raw HTML', async () => {
  server.workflowViews.t1 = mixedView({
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

  at({ page: 'execution', id: 't1' })
  await mount(zh)

  const posts = () => server.requests.filter(r => r.method === 'POST' && r.path === 'tickets/t1/workflow')

  // Raw HTML in prompt/output is rendered strictly as text, never executed or inserted as DOM elements!
  expect(document.querySelectorAll('.dt-section img, .dt-section script')).toHaveLength(0)
  expect(text()).toContain('<img src=x onerror="window.__xss=1">')

  // Type draft comment in `rev#2` AND answer in `ask#3`.
  const revComment = field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`)
  const askInput = field<HTMLTextAreaElement>(`ask · ${zh['workflow.inputValue']}`)
  await type(revComment, '请补充取消测试')
  await type(askInput, 'yes')

  // Submit `ask#3` (omits outcome when outcomes is empty!) -> real panel-server bumps revision 8 -> 9; `rev#2` comment stays intact!
  await click(zh['workflow.input'])
  expect(posts()[0]!.body).toEqual({
    assignment_id: 'a1', step: 'ask', round: 3, revision: 8, action: 'input', value: 'yes',
  })
  expect(server.workflowViews.t1!.revision).toBe(9)
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('请补充取消测试')

  // Simulate another tab/executor bumping revision 9 -> 11 while `rev#2` remains review.
  server.workflowViews.t1 = { ...server.workflowViews.t1!, revision: 11 }

  // Submit `rev#2` with stale revision 9 -> real 409 conflict: reloads to revision 11, shows stale notice, does NOT auto-retry, keeps comment!
  await click(zh['workflow.sendBack'])
  expect(posts()).toHaveLength(2)
  expect(posts()[1]!.body).toMatchObject({ step: 'rev', round: 2, revision: 9 })
  expect(text()).toContain(zh['workflow.staleTurn'])
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('请补充取消测试')

  // On next manual submit (at revision 11), advance rev to round 4 after POST succeeds -> new round MUST have EMPTY comment!
  server.respondToWorkflow = async req => {
    if (req.method === 'POST') {
      const current = server.workflowViews.t1!
      server.workflowViews.t1 = {
        ...current,
        revision: 12,
        batch: [{ ...current.batch[0]!, round: 4, phase: 'review' }],
      }
      return { status: 200, body: { accepted: true } }
    }
    return undefined
  }
  await click(zh['workflow.sendBack'])
  expect(posts()[2]!.body).toEqual({
    assignment_id: 'a1', step: 'rev', round: 2, revision: 11,
    action: 'send_back', outcome: 'rework', comment: '请补充取消测试',
  })
  expect(text()).toContain(zh['workflow.round'].replace('{round}', '4'))
  expect(field<HTMLTextAreaElement>(`rev · ${zh['workflow.comment']}`).value).toBe('')

  // Terminal run phase is strictly read-only even if batch still contains review/input turns.
  server.respondToWorkflow = undefined
  server.workflowViews.t1 = { ...server.workflowViews.t1!, phase: 'blocked', error: 'Approval revoked' }
  await remount(zh)
  expect(text()).toContain('Approval revoked')
  expect(all('button').some(btn => btn.textContent?.trim() === zh['workflow.pass'])).toBe(false)
  expect(all('button').some(btn => btn.textContent?.trim() === zh['workflow.sendBack'])).toBe(false)
})

it('guards against double submission until reload settles and surfaces corruptSnapshot 409 with reload', async () => {
  server.workflowViews.t1 = mixedView()
  let releasePost: (() => void) | undefined
  let corrupt = false

  server.respondToWorkflow = async req => {
    if (corrupt && req.method === 'GET') return { status: 409, body: { error: 'Corrupt snapshot', code: 'corruptSnapshot' } }
    if (req.method === 'POST') {
      await new Promise<void>(resolve => { releasePost = resolve })
    }
    return undefined
  }

  at({ page: 'execution', id: 't1' })
  await mount(zh)

  const passBtn = find(zh['workflow.pass'])
  await act(async () => { passBtn.click(); passBtn.click() })
  expect(server.requests.filter(r => r.method === 'POST' && r.path === 'tickets/t1/workflow')).toHaveLength(1)
  expect((passBtn as HTMLButtonElement).disabled).toBe(true)

  // Resolve POST and let reload run -> if reload returns corruptSnapshot 409, poll-paused error banner appears and actions stay disabled!
  corrupt = true
  await act(async () => { releasePost!() })
  await settle()
  expect(text()).toContain(zh['workflow.error.corruptSnapshot'])
  expect(text()).toContain(zh['workflow.pollPaused'])
  expect((find(zh['workflow.pass']) as HTMLButtonElement).disabled).toBe(true)
})
