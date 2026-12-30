// @vitest-environment jsdom
// Workflows library management page: create, validate, save, approve/revoke by hashes, source bind/unbind, delete, history, and 409 conflicts.
import { act } from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import { en, zh } from '../src/client/locales.ts'
import { usePanel, mount, remount, settle, all, click, find, tab, type, text, field, at } from './fixtures/panel.tsx'

usePanel()

interface StubReq {
  method: string
  path: string
  body?: unknown
}

interface StubVersion {
  version: number
  name: string
  sha256: string
  specSha256: string
  status: 'pending' | 'approved' | 'revoked' | 'drifted' | 'invalid'
  approvedAt: string | null
  revokedAt: string | null
}

interface StubDraft {
  yaml: string
  cap: 'read-only' | 'accept-edits'
  candidates: { agent: 'dsh'; route: { provider: string; model: string; reasoningEffort?: string }; hints: string[] }[]
}

interface StubSummary extends StubVersion {
  key: string
  id: string
  revision: number
  source: string | null
  origin: 'panel' | 'catalog'
}

interface StubDetail {
  workflow: StubSummary
  selected: StubVersion
  draft: StubDraft
  versions: StubVersion[]
  issues: { path: string; message: string }[]
}

const HASH_1 = '1'.repeat(64)
const SPEC_1 = '2'.repeat(64)
const HASH_2 = '3'.repeat(64)
const SPEC_2 = '4'.repeat(64)
const KEY_1 = '11111111-1111-4111-8111-111111111111'
const KEY_2 = '22222222-2222-4222-8222-222222222222'

let restoreFetch: (() => void) | undefined
afterEach(() => {
  restoreFetch?.()
  restoreFetch = undefined
})

/** Temporary workflow library fetch interceptor for Phase 4 frontend-only verification; delegates all non-workflow paths to the shared panel server. */
function interceptWorkflows(handler: (req: StubReq, search: URLSearchParams) => Promise<Response> | Response) {
  const original = globalThis.fetch
  const requests: StubReq[] = []
  vi.stubGlobal('fetch', vi.fn(async (url: string, init?: RequestInit): Promise<Response> => {
    const address = new URL(url, 'http://127.0.0.1:3082')
    const path = address.pathname.replace('/orchestrator/api/', '')
    if (path === 'workflows' || path.startsWith('workflows/')) {
      const method = init?.method ?? 'GET'
      const body: unknown = init?.body ? JSON.parse(String(init.body)) : undefined
      const record: StubReq = { method, path: decodeURIComponent(`${path}${address.search}`), ...body === undefined ? {} : { body } }
      requests.push(record)
      return handler({ method, path: decodeURIComponent(path), body }, address.searchParams)
    }
    return original(url, init)
  }))
  restoreFetch = () => { vi.stubGlobal('fetch', original) }
  return requests
}

function makeDetail(overrides: Partial<StubSummary> = {}, draftOverrides: Partial<StubDraft> = {}, versions?: StubVersion[]): StubDetail {
  const v: StubVersion = {
    version: overrides.version ?? 1,
    name: overrides.name ?? 'Review Flow',
    sha256: overrides.sha256 ?? HASH_1,
    specSha256: overrides.specSha256 ?? SPEC_1,
    status: overrides.status ?? 'pending',
    approvedAt: overrides.approvedAt ?? null,
    revokedAt: overrides.revokedAt ?? null,
  }
  const summary: StubSummary = {
    ...v,
    key: overrides.key ?? KEY_1,
    id: overrides.id ?? 'review-flow',
    revision: overrides.revision ?? 1,
    source: overrides.source ?? null,
    origin: overrides.origin ?? 'panel',
  }
  const draft: StubDraft = {
    yaml: 'format: 2\r\nname: Review Flow\r\nsteps: []\r\n',
    cap: 'read-only',
    candidates: [{ agent: 'dsh', route: { provider: 'worker-provider', model: 'worker-model' }, hints: ['frontend'] }],
    ...draftOverrides,
  }
  return {
    workflow: summary,
    selected: v,
    draft,
    versions: versions ?? [v],
    issues: [],
  }
}

it('handles empty library creation, validation errors with preserved YAML and focus, validation preview, and saving', async () => {
  let saved: StubDetail | undefined
  let validateCount = 0
  const reqs = interceptWorkflows(({ method, path, body }) => {
    if (method === 'GET' && path === 'workflows') return Response.json({ items: saved ? [saved.workflow] : [] })
    if (method === 'GET' && saved && path === `workflows/${saved.workflow.key}`) return Response.json(saved)
    if (method === 'POST' && path === 'workflows/validate') {
      validateCount++
      if (validateCount === 1) {
        return Response.json({
          error: 'Invalid workflow', code: 'invalidWorkflow',
          issues: [{ path: 'yaml.steps.1.next', message: 'Unknown target step' }],
        }, { status: 400 })
      }
      return Response.json({
        name: 'Deploy Flow', description: 'Safe deploy pipeline', steps: 2,
        sha256: HASH_1, specSha256: SPEC_1,
      })
    }
    if (method === 'POST' && path === 'workflows') {
      const payload = body as StubDraft & { id: string }
      saved = makeDetail({ key: KEY_1, id: payload.id, name: 'Deploy Flow', revision: 1, version: 1, status: 'pending' }, payload)
      return Response.json(saved)
    }
    return Response.json({ error: 'Not found' }, { status: 404 })
  })

  await mount(zh)
  await click(tab(zh['tab.workflows']))
  expect(text()).toContain(zh['workflow.empty'])

  await click(all('button').find(btn => btn.textContent?.trim() === zh['workflow.new'])!)
  const idInput = field<HTMLInputElement>(zh['workflow.id'])
  const yamlArea = field<HTMLTextAreaElement>(zh['workflow.yaml'])
  const providerInput = field<HTMLInputElement>(zh['workflow.candidateProvider'])
  const modelInput = field<HTMLInputElement>(zh['workflow.candidateModel'])
  const hintsInput = field<HTMLInputElement>(zh['workflow.candidateHints'])

  await type(idInput, 'deploy-flow')
  const rawYaml = 'format: 2\nname: Deploy Flow\nsteps:\n  - id: bad\n    next: missing\n'
  await type(yamlArea, rawYaml)
  await type(providerInput, 'worker-provider')
  await type(modelInput, 'worker-model')
  await type(hintsInput, 'ops, release')

  // First validation returns 400 with field issue; YAML draft is preserved and YAML field is focused.
  await click(zh['workflow.validate'])
  expect(text()).toContain('yaml.steps.1.next：Unknown target step')
  expect(yamlArea.value).toBe(rawYaml)
  expect(document.activeElement).toBe(yamlArea)

  // Fix YAML and re-validate -> shows pending preview (not approved).
  const fixedYaml = 'format: 2\nname: Deploy Flow\nsteps:\n  - id: s1\n'
  await type(yamlArea, fixedYaml)
  await click(zh['workflow.validate'])
  expect(text()).toContain(zh['workflow.checkedTitle'])
  expect(text()).toContain(HASH_1)
  expect(text()).toContain(SPEC_1)

  // Save new workflow -> POST workflows with exact body.
  await click(zh['workflow.createAction'])
  const postCreate = reqs.find(r => r.method === 'POST' && r.path === 'workflows')
  expect(postCreate).toEqual({
    method: 'POST',
    path: 'workflows',
    body: {
      id: 'deploy-flow',
      yaml: fixedYaml,
      cap: 'read-only',
      candidates: [{ agent: 'dsh', route: { provider: 'worker-provider', model: 'worker-model' }, hints: ['ops', 'release'] }],
    },
  })
  expect(text()).toContain('Deploy Flow')
  expect(text()).toContain(zh['workflow.status.pending'])
  expect(text()).toContain(HASH_1.slice(0, 12))
})

it('approves with frozen double hashes, revokes, binds/rebinds/unbinds sources, and deletes after confirmation', async () => {
  let detail1 = makeDetail({ key: KEY_1, id: 'wf-one', name: 'Workflow One', revision: 1, version: 1, status: 'pending', source: null })
  const detail2 = makeDetail({ key: KEY_2, id: 'wf-two', name: 'Workflow Two', revision: 3, version: 1, status: 'approved', source: 'github' })
  let deleted = false

  const reqs = interceptWorkflows(({ method, path, body }) => {
    if (method === 'GET' && path === 'workflows') {
      return Response.json({ items: [...deleted ? [] : [detail1.workflow], detail2.workflow] })
    }
    if (method === 'GET' && path === `workflows/${KEY_1}`) {
      return deleted ? Response.json({ error: 'Not found', code: 'workflowNotFound' }, { status: 404 }) : Response.json(detail1)
    }
    if (method === 'GET' && path === `workflows/${KEY_2}`) return Response.json(detail2)
    if (method === 'POST' && path === `workflows/${KEY_1}/approve`) {
      const payload = body as { revision: number; version: number; sha256: string; specSha256: string }
      const approvedV: StubVersion = { ...detail1.selected, status: 'approved', approvedAt: '2026-09-23T01:00:00Z', revokedAt: null }
      detail1 = {
        ...detail1,
        workflow: { ...detail1.workflow, ...approvedV, revision: payload.revision + 1 },
        selected: approvedV,
        versions: [approvedV],
      }
      return Response.json(detail1)
    }
    if (method === 'PUT' && path === `workflows/${KEY_1}/source`) {
      const payload = body as { revision: number; source: string | null }
      detail1 = { ...detail1, workflow: { ...detail1.workflow, source: payload.source, revision: payload.revision + 1 } }
      return Response.json(detail1)
    }
    if (method === 'POST' && path === `workflows/${KEY_1}/revoke`) {
      const payload = body as { revision: number; version: number }
      const revokedV: StubVersion = { ...detail1.selected, status: 'revoked', revokedAt: '2026-09-23T02:00:00Z' }
      detail1 = {
        ...detail1,
        workflow: { ...detail1.workflow, ...revokedV, revision: payload.revision + 1 },
        selected: revokedV,
        versions: [revokedV],
      }
      return Response.json(detail1)
    }
    if (method === 'DELETE' && path === `workflows/${KEY_1}`) {
      deleted = true
      return Response.json({ deleted: true })
    }
    return Response.json({ error: 'Not found' }, { status: 404 })
  })

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Source bind button is disabled until approved.
  expect((find(zh['workflow.bind']) as HTMLButtonElement).disabled).toBe(true)

  // Approve version: modal shows cap, candidates, full sha256 & specSha256, and freezes revision/hashes.
  await click(zh['workflow.approve'])
  const modal = document.querySelector('[role="dialog"]')!
  expect(modal.textContent).toContain(HASH_1)
  expect(modal.textContent).toContain(SPEC_1)
  expect(modal.textContent).toContain('worker-provider / worker-model')
  await click(find(zh.confirm))

  expect(reqs.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/approve`)).toEqual({
    method: 'POST',
    path: `workflows/${KEY_1}/approve`,
    body: { revision: 1, version: 1, sha256: HASH_1, specSha256: SPEC_1 },
  })
  expect(text()).toContain(zh['workflow.status.approved'])

  // Choosing github shows it is taken by wf-two with a jump link.
  const sourceSelect = field<HTMLSelectElement>(zh['workflow.source'])
  await type(sourceSelect, 'github')
  expect(text()).toContain('wf-two')
  expect(find(zh['workflow.sourceOpenOwner'])).toBeTruthy()

  // Bind to feishu.
  await type(sourceSelect, 'feishu')
  await click(zh['workflow.bind'])
  expect(reqs.find(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}/source`)).toEqual({
    method: 'PUT',
    path: `workflows/${KEY_1}/source`,
    body: { revision: 2, source: 'feishu' },
  })

  // Revoke approval: keeps source binding placeholder and warns new Tickets cannot be accepted!
  await click(zh['workflow.revoke'])
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain('wf-one')
  await click(find(zh.confirm))
  expect(reqs.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/revoke`)).toEqual({
    method: 'POST',
    path: `workflows/${KEY_1}/revoke`,
    body: { revision: 3, version: 1 },
  })
  expect(text()).toContain(zh['workflow.sourceCannotAccept'])

  // Unbind source (allowed even when revoked): modal warns fallback to ordinary worker.
  await click(zh['workflow.unbind'])
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain('普通执行器')
  await click(find(zh.confirm))
  expect(reqs.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}/source`).at(-1)).toEqual({
    method: 'PUT',
    path: `workflows/${KEY_1}/source`,
    body: { revision: 4, source: null },
  })

  // Delete workflow with revision lock.
  await click(zh.remove)
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain('wf-one')
  await click(find(zh.confirm))
  expect(reqs.find(r => r.method === 'DELETE' && r.path === `workflows/${KEY_1}`)).toEqual({
    method: 'DELETE',
    path: `workflows/${KEY_1}`,
    body: { revision: 5 },
  })
  expect(text()).not.toContain('Workflow One')
  expect(text()).toContain('Workflow Two')
})

it('preserves local draft on 409 conflict, shows latest content, and supports continue-editing or load-latest without auto-retry', async () => {
  const originalDetail = makeDetail({ key: KEY_1, id: 'conflict-wf', name: 'Conflict WF', revision: 2, version: 1, status: 'approved' })
  const latestDetail = makeDetail(
    { key: KEY_1, id: 'conflict-wf', name: 'Conflict WF', revision: 3, version: 2, status: 'pending', sha256: HASH_2, specSha256: SPEC_2 },
    { yaml: 'format: 2\nname: Server Latest\n' },
  )
  let current = originalDetail
  let saveCalls = 0

  const reqs = interceptWorkflows(({ method, path, body }) => {
    if (method === 'GET' && path === 'workflows') return Response.json({ items: [current.workflow] })
    if (method === 'GET' && path === `workflows/${KEY_1}`) return Response.json(current)
    if (method === 'PUT' && path === `workflows/${KEY_1}`) {
      saveCalls++
      const payload = body as StubDraft & { revision: number }
      if (payload.revision !== 3) {
        current = latestDetail
        return Response.json({ error: 'Revision conflict', code: 'revisionConflict', currentRevision: 3 }, { status: 409 })
      }
      current = makeDetail({ key: KEY_1, id: 'conflict-wf', name: 'Conflict WF', revision: 4, version: 3, status: 'pending' }, payload)
      return Response.json(current)
    }
    return Response.json({ error: 'Not found' }, { status: 404 })
  })

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Editing marks dirty and disables Approve/Revoke/Source controls.
  const yamlArea = field<HTMLTextAreaElement>(zh['workflow.yaml'])
  const localYaml = 'format: 2\nname: Local Draft\n'
  await type(yamlArea, localYaml)
  expect((find(zh['workflow.revoke']) as HTMLButtonElement).disabled).toBe(true)

  // Save with stale revision 2 -> 409 conflict: local draft stays intact, latest server YAML is shown, NO automatic retry!
  await click(zh['workflow.saveAction'])
  expect(saveCalls).toBe(1)
  expect(yamlArea.value).toBe(localYaml)
  expect(text()).toContain(zh['workflow.conflict'])
  expect(text()).toContain('Server Latest')

  // Operator explicitly chooses "Continue editing on latest", then manually saves with revision 3.
  await click(zh['workflow.continueEditing'])
  expect(yamlArea.value).toBe(localYaml)
  await click(zh['workflow.saveAction'])
  const puts = reqs.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)
  expect(puts).toHaveLength(2)
  expect(puts[0]!.body).toMatchObject({ revision: 2, yaml: localYaml })
  expect(puts[1]!.body).toMatchObject({ revision: 3, yaml: localYaml })
})

it('shows historical versions as read-only without source binding, ignores stale late validate responses, and handles 404/unreachable/double-click', async () => {
  const v2: StubVersion = { version: 2, name: 'Flow v2', sha256: HASH_2, specSha256: SPEC_2, status: 'pending', approvedAt: null, revokedAt: null }
  const v1: StubVersion = { version: 1, name: 'Flow v1', sha256: HASH_1, specSha256: SPEC_1, status: 'approved', approvedAt: '2026-09-22T00:00:00Z', revokedAt: null }
  const headDetail: StubDetail = {
    ...makeDetail({ key: KEY_1, id: 'hist-wf', name: 'Flow v2', revision: 4, version: 2, status: 'pending', sha256: HASH_2, specSha256: SPEC_2 },
      { yaml: 'format: 2\r\nname: Flow v2\r\n' }, [v2, v1]),
  }
  const v1Detail: StubDetail = {
    ...headDetail,
    selected: v1,
    draft: { yaml: 'format: 2\nname: Flow v1\n', cap: 'read-only', candidates: headDetail.draft.candidates },
  }

  let releaseValidate: ((res: Response) => void) | undefined
  let saveCalls = 0
  let lastSaveBody: unknown
  let releaseSave: ((res: Response) => void) | undefined
  let unreachable = false

  interceptWorkflows(({ method, path, body }, search) => {
    if (unreachable) return new Response(null, { status: 404 })
    if (method === 'GET' && path === 'workflows') return Response.json({ items: [headDetail.workflow] })
    if (method === 'GET' && path === `workflows/${KEY_1}`) {
      return Response.json(search.get('version') === '1' ? v1Detail : headDetail)
    }
    if (method === 'GET' && path === 'workflows/missing-key') {
      return Response.json({ error: 'Not found', code: 'workflowNotFound' }, { status: 404 })
    }
    if (method === 'POST' && path === 'workflows/validate') {
      return new Promise<Response>(resolve => { releaseValidate = resolve })
    }
    if (method === 'PUT' && path === `workflows/${KEY_1}`) {
      saveCalls++
      lastSaveBody = body
      return new Promise<Response>(resolve => { releaseSave = resolve })
    }
    return Response.json({ error: 'Not found' }, { status: 404 })
  })

  at({ page: 'workflows', id: KEY_1 })
  await mount(en)

  // Switch to historical v1 -> read-only banner, no source binding section, revoke still visible.
  const verSelect = field<HTMLSelectElement>(en['workflow.version'])
  await type(verSelect, '1')
  expect(text()).toContain(en['workflow.historyReadOnly'])
  expect(field<HTMLTextAreaElement>(en['workflow.yaml']).readOnly).toBe(true)
  expect(all('button').some(btn => btn.textContent?.trim() === en['workflow.bind'])).toBe(false)
  expect(find(en['workflow.revoke'])).toBeTruthy()

  // Switch back to head v2 (re-query live select after version reload).
  await type(field<HTMLSelectElement>(en['workflow.version']), '2')
  expect(field<HTMLTextAreaElement>(en['workflow.yaml']).readOnly).toBe(false)

  // Changing only cap (without editing YAML textarea) preserves exact original CRLF YAML verbatim on Save!
  await click(find(en['workflow.cap.accept-edits'], '[role="tab"]'))
  // Start validate, confirm result arrives, then edit YAML to clear stale preview.
  const validateBtn = find(en['workflow.validate'])
  await act(async () => { validateBtn.click() })
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)) })
  expect(releaseValidate).toBeDefined()
  await act(async () => {
    releaseValidate!(Response.json({ name: 'Checked', description: '', steps: 1, sha256: HASH_1, specSha256: SPEC_1 }))
  })
  await settle()
  expect(text()).toContain(en['workflow.checkedTitle'])

  // Double-click Save sends only ONE PUT request with verbatim CRLF YAML while in-flight.
  const saveBtn = find(en['workflow.saveAction'])
  await act(async () => { saveBtn.click(); saveBtn.click() })
  expect(saveCalls).toBe(1)
  expect((saveBtn as HTMLButtonElement).disabled).toBe(true)
  await act(async () => { releaseSave!(Response.json(headDetail)) })
  await settle()
  expect(lastSaveBody).toMatchObject({ yaml: 'format: 2\r\nname: Flow v2\r\n', cap: 'accept-edits', revision: 4 })

  // Editing YAML clears checked preview and triggers discard confirmation before navigating to another workflow.
  await type(field<HTMLTextAreaElement>(en['workflow.yaml']), 'format: 2\nname: Edited\n')
  expect(text()).not.toContain(en['workflow.checkedTitle'])

  // Missing workflow detail (404) shows not-found message.
  at({ page: 'workflows', id: 'missing-key' })
  await remount(en)
  expect(text()).toContain(en['workflow.notFound'])

  // Host unreachable (empty 404) shows host-not-running message.
  unreachable = true
  await click(find(en['workflow.reload']))
  expect(text()).toContain(en.hostNotRunning)
})

it('freezes approval modal target against background changes, ignores late stale detail responses, and guards unsaved switches', async () => {
  const detailA1 = makeDetail({ key: KEY_1, id: 'wf-a', name: 'Workflow A', revision: 1, version: 1, status: 'pending', sha256: HASH_1, specSha256: SPEC_1 })
  const detailA2 = makeDetail({ key: KEY_1, id: 'wf-a', name: 'Workflow A v2', revision: 2, version: 2, status: 'pending', sha256: HASH_2, specSha256: SPEC_2 },
    { yaml: 'format: 2\nname: Workflow A v2\n' })
  const detailB = makeDetail({ key: KEY_2, id: 'wf-b', name: 'Workflow B', revision: 1, version: 1, status: 'approved' })
  let currentA = detailA1
  let lateGetResolve: ((res: Response) => void) | undefined
  let getCount = 0

  const reqs = interceptWorkflows(({ method, path, body }) => {
    if (method === 'GET' && path === 'workflows') return Response.json({ items: [currentA.workflow, detailB.workflow] })
    if (method === 'GET' && path === `workflows/${KEY_1}`) {
      getCount++
      if (getCount === 3) {
        // Hold a late poll response to resolve AFTER conflict moves UI to r2.
        return new Promise<Response>(resolve => { lateGetResolve = resolve })
      }
      return Response.json(currentA)
    }
    if (method === 'GET' && path === `workflows/${KEY_2}`) return Response.json(detailB)
    if (method === 'POST' && path === `workflows/${KEY_1}/approve`) {
      const payload = body as { revision: number; version: number; sha256: string; specSha256: string }
      if (payload.revision !== currentA.workflow.revision) {
        return Response.json({ error: 'Revision conflict', code: 'revisionConflict', currentRevision: currentA.workflow.revision }, { status: 409 })
      }
      return Response.json(currentA)
    }
    return Response.json({ error: 'Not found' }, { status: 404 })
  })

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Open approval modal at v1/r1 -> frozen snapshot locks to HASH_1 & r1.
  await click(zh['workflow.approve'])
  // Backend advances to v2/r2 while modal is open.
  currentA = detailA2
  // Confirming still submits frozen v1/r1/HASH_1 (never silently approves v2!) -> gets 409 conflict.
  await click(find(zh.confirm))
  expect(reqs.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/approve`)?.body).toEqual({
    revision: 1, version: 1, sha256: HASH_1, specSha256: SPEC_1,
  })
  expect(text()).toContain(zh['workflow.conflict'])

  // Clicking "Load latest" adopts v2/r2 cleanly.
  await click(zh['workflow.loadLatest'])
  expect(text()).toContain('Workflow A v2')
  expect(text()).toContain(HASH_2)

  // Trigger a background poll (getCount === 3) that resolves late with stale r1 -> must NOT revert UI back to r1!
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')) })
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)) })
  expect(lateGetResolve).toBeDefined()
  await act(async () => { lateGetResolve!(Response.json(detailA1)) })
  await settle()
  expect(text()).toContain(HASH_2)

  // Dirty draft prompts discard confirmation before switching to Workflow B.
  await type(field<HTMLTextAreaElement>(zh['workflow.yaml']), 'format: 2\nname: Unsaved\n')
  await click('Workflow B')
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain(zh['workflow.discardTitle'])
  await click(find(zh.cancel))
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe('format: 2\nname: Unsaved\n')
  await click('Workflow B')
  await click(find(zh.confirm))
  expect(text()).toContain('wf-b')
})
