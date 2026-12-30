// @vitest-environment jsdom
// Workflows library management page: create, validate, save, approve/revoke by hashes, source bind/unbind, delete, history, and 409 conflicts.
import { act } from 'react'
import { expect, it } from 'vitest'
import { validateWorkflow } from '../src/app/workflow-library.ts'
import type { WorkflowDetail, WorkflowDraft, WorkflowSummary, WorkflowVersionInfo } from '../src/client/api.ts'
import { en, zh } from '../src/client/locales.ts'
import { usePanel, mount, remount, settle, all, click, find, tab, type, text, field, at } from './fixtures/panel.tsx'
import { server } from './fixtures/panel-server.ts'

usePanel()

const KEY_1 = '11111111-1111-4111-8111-111111111111'
const KEY_2 = '22222222-2222-4222-8222-222222222222'
const MISSING_KEY = '33333333-3333-4333-8333-333333333333'

const yamlOf = (name: string, eol = '\n', extra = ''): string => [
  'format: 2',
  `name: ${name}`,
  `description: ${name} pipeline`,
  'steps:',
  '  - id: s1',
  '    name: Step 1',
  '    mode: input',
  '    prompt: Confirm target scope',
  '    next: done',
  ...extra ? [extra] : [],
].join(eol) + eol

function makeDetail(
  overrides: Partial<WorkflowSummary> = {},
  draftOverrides: Partial<WorkflowDraft> = {},
  versions?: WorkflowVersionInfo[],
): WorkflowDetail {
  const draft: WorkflowDraft = {
    yaml: yamlOf(overrides.name ?? 'Review Flow', '\r\n'),
    cap: 'read-only',
    candidates: [{ agent: 'dsh', route: { provider: 'worker-provider', model: 'worker-model' }, hints: ['frontend'] }],
    ...draftOverrides,
  }
  const checked = validateWorkflow(draft)
  const v: WorkflowVersionInfo = {
    version: overrides.version ?? 1,
    name: overrides.name ?? checked.name,
    sha256: overrides.sha256 ?? checked.sha256,
    specSha256: overrides.specSha256 ?? checked.specSha256,
    status: overrides.status ?? 'pending',
    approvedAt: overrides.approvedAt ?? null,
    revokedAt: overrides.revokedAt ?? null,
  }
  const summary: WorkflowSummary = {
    ...v,
    key: overrides.key ?? KEY_1,
    id: overrides.id ?? 'review-flow',
    revision: overrides.revision ?? 1,
    source: overrides.source ?? null,
    origin: overrides.origin ?? 'panel',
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
  const badYaml = [
    'format: 2',
    'name: Deploy Flow',
    'description: Safe deploy pipeline',
    'steps:',
    '  - id: s1',
    '    name: Step 1',
    '    mode: input',
    '    prompt: Confirm',
    '    next: bad',
    '  - id: bad',
    '    name: Bad step',
    '    mode: auto',
    '    prompt: Check',
    '    next: missing',
  ].join('\n') + '\n'
  await type(yamlArea, badYaml)
  await type(providerInput, 'worker-provider')
  await type(modelInput, 'worker-model')
  await type(hintsInput, 'ops, release')

  // First validation returns real 400 invalidWorkflow with field issue; YAML draft is preserved and YAML field is focused.
  await click(zh['workflow.validate'])
  expect(text()).toContain('yaml.steps.1.next：')
  expect(yamlArea.value).toBe(badYaml)
  expect(document.activeElement).toBe(yamlArea)

  // Fix YAML and re-validate -> shows pending preview with exact computed hashes (not approved).
  const fixedYaml = yamlOf('Deploy Flow')
  const expected = validateWorkflow({
    yaml: fixedYaml,
    cap: 'read-only',
    candidates: [{ agent: 'dsh', route: { provider: 'worker-provider', model: 'worker-model' }, hints: ['ops', 'release'] }],
  })
  await type(yamlArea, fixedYaml)
  await click(zh['workflow.validate'])
  expect(text()).toContain(zh['workflow.checkedTitle'])
  expect(text()).toContain(expected.sha256)
  expect(text()).toContain(expected.specSha256)

  // Save new workflow -> POST workflows with exact body via shared panel-server.
  await click(zh['workflow.createAction'])
  const postCreate = server.requests.find(r => r.method === 'POST' && r.path === 'workflows')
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
  expect(text()).toContain(expected.sha256.slice(0, 12))
  expect(Object.keys(server.workflowDetails)).toHaveLength(1)
})

it('approves with frozen double hashes, revokes, binds/rebinds/unbinds sources, and deletes after confirmation', async () => {
  const detail1 = makeDetail({ key: KEY_1, id: 'wf-one', name: 'Workflow One', revision: 1, version: 1, status: 'pending', source: null })
  const detail2 = makeDetail({ key: KEY_2, id: 'wf-two', name: 'Workflow Two', revision: 3, version: 1, status: 'approved', approvedAt: '2026-09-23T00:00:00Z', source: 'github' })
  server.workflowDetails[KEY_1] = detail1
  server.workflowDetails[KEY_2] = detail2

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Source bind button is disabled until approved.
  expect((find(zh['workflow.bind']) as HTMLButtonElement).disabled).toBe(true)

  // Approve version: modal shows cap, candidates, full sha256 & specSha256, and freezes revision/hashes.
  await click(zh['workflow.approve'])
  const modal = document.querySelector('[role="dialog"]')!
  expect(modal.textContent).toContain(detail1.selected.sha256)
  expect(modal.textContent).toContain(detail1.selected.specSha256)
  expect(modal.textContent).toContain('worker-provider / worker-model')
  await click(find(zh.confirm))

  expect(server.requests.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/approve`)).toEqual({
    method: 'POST',
    path: `workflows/${KEY_1}/approve`,
    body: { revision: 1, version: 1, sha256: detail1.selected.sha256, specSha256: detail1.selected.specSha256 },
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
  expect(server.requests.find(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}/source`)).toEqual({
    method: 'PUT',
    path: `workflows/${KEY_1}/source`,
    body: { revision: 2, source: 'feishu' },
  })

  // Revoke approval: keeps source binding placeholder and warns new Tickets cannot be accepted!
  await click(zh['workflow.revoke'])
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain('wf-one')
  await click(find(zh.confirm))
  expect(server.requests.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/revoke`)).toEqual({
    method: 'POST',
    path: `workflows/${KEY_1}/revoke`,
    body: { revision: 3, version: 1 },
  })
  expect(text()).toContain(zh['workflow.sourceCannotAccept'])

  // Unbind source (allowed even when revoked): modal warns fallback to ordinary worker.
  await click(zh['workflow.unbind'])
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain('普通执行器')
  await click(find(zh.confirm))
  expect(server.requests.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}/source`).at(-1)).toEqual({
    method: 'PUT',
    path: `workflows/${KEY_1}/source`,
    body: { revision: 4, source: null },
  })

  // Delete workflow with revision lock.
  await click(zh.remove)
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain('wf-one')
  await click(find(zh.confirm))
  expect(server.requests.find(r => r.method === 'DELETE' && r.path === `workflows/${KEY_1}`)).toEqual({
    method: 'DELETE',
    path: `workflows/${KEY_1}`,
    body: { revision: 5 },
  })
  expect(server.workflowDetails[KEY_1]).toBeUndefined()
  expect(text()).not.toContain('Workflow One')
  expect(text()).toContain('Workflow Two')
})

it('preserves local draft on 409 conflict, shows latest content, and supports continue-editing or load-latest without auto-retry', async () => {
  const originalDetail = makeDetail({ key: KEY_1, id: 'conflict-wf', name: 'Conflict WF', revision: 2, version: 1, status: 'approved', approvedAt: '2026-09-22T00:00:00Z' })
  const latestDetail = makeDetail(
    { key: KEY_1, id: 'conflict-wf', name: 'Server Latest', revision: 3, version: 2, status: 'pending' },
    { yaml: yamlOf('Server Latest') },
  )
  server.workflowDetails[KEY_1] = originalDetail

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Editing marks dirty and disables Approve/Revoke/Source controls.
  const yamlArea = field<HTMLTextAreaElement>(zh['workflow.yaml'])
  const localYaml = yamlOf('Local Draft')
  await type(yamlArea, localYaml)
  expect((find(zh['workflow.revoke']) as HTMLButtonElement).disabled).toBe(true)

  // Another operator advances the workflow to revision 3 on the server before Save.
  server.workflowDetails[KEY_1] = latestDetail

  // Save with stale revision 2 -> real 409 conflict: local draft stays intact, latest server YAML is shown, NO automatic retry!
  await click(zh['workflow.saveAction'])
  expect(server.requests.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)).toHaveLength(1)
  expect(yamlArea.value).toBe(localYaml)
  expect(text()).toContain(zh['workflow.conflict'])
  expect(text()).toContain('Server Latest')

  // Operator explicitly chooses "Continue editing on latest", then manually saves with revision 3.
  await click(zh['workflow.continueEditing'])
  expect(yamlArea.value).toBe(localYaml)
  await click(zh['workflow.saveAction'])
  const puts = server.requests.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)
  expect(puts).toHaveLength(2)
  expect(puts[0]!.body).toMatchObject({ revision: 2, yaml: localYaml })
  expect(puts[1]!.body).toMatchObject({ revision: 3, yaml: localYaml })
  expect(server.workflowDetails[KEY_1]!.workflow.revision).toBe(4)
})

it('shows historical versions as read-only without source binding, preserves CRLF YAML verbatim, prevents double-click save, and handles 404/unreachable', async () => {
  const v1Draft: WorkflowDraft = {
    yaml: yamlOf('Flow v1'),
    cap: 'read-only',
    candidates: [{ agent: 'dsh', route: { provider: 'worker-provider', model: 'worker-model' }, hints: ['frontend'] }],
  }
  const v2Draft: WorkflowDraft = {
    yaml: yamlOf('Flow v2', '\r\n'),
    cap: 'read-only',
    candidates: [{ agent: 'dsh', route: { provider: 'worker-provider', model: 'worker-model' }, hints: ['frontend'] }],
  }
  const c1 = validateWorkflow(v1Draft)
  const c2 = validateWorkflow(v2Draft)
  const v1: WorkflowVersionInfo = { version: 1, name: c1.name, sha256: c1.sha256, specSha256: c1.specSha256, status: 'approved', approvedAt: '2026-09-22T00:00:00Z', revokedAt: null }
  const v2: WorkflowVersionInfo = { version: 2, name: c2.name, sha256: c2.sha256, specSha256: c2.specSha256, status: 'pending', approvedAt: null, revokedAt: null }
  const headDetail: WorkflowDetail = {
    workflow: { ...v2, key: KEY_1, id: 'hist-wf', revision: 4, source: null, origin: 'panel' },
    selected: v2,
    draft: v2Draft,
    versions: [v2, v1],
    issues: [],
  }
  server.workflowDetails[KEY_1] = headDetail
  server.workflowDrafts[KEY_1] = { 1: v1Draft }

  let releaseValidate: (() => void) | undefined
  let releaseSave: (() => void) | undefined
  server.respondToWorkflow = async req => {
    if (req.method === 'POST' && req.path === 'workflows/validate') {
      await new Promise<void>(resolve => { releaseValidate = resolve })
    }
    if (req.method === 'PUT' && req.path === `workflows/${KEY_1}`) {
      await new Promise<void>(resolve => { releaseSave = resolve })
    }
    return undefined
  }

  at({ page: 'workflows', id: KEY_1 })
  await mount(en)

  // Switch to historical v1 -> read-only banner, no source binding section, revoke still visible.
  const verSelect = field<HTMLSelectElement>(en['workflow.version'])
  await type(verSelect, '1')
  expect(text()).toContain(en['workflow.historyReadOnly'])
  expect(field<HTMLTextAreaElement>(en['workflow.yaml']).readOnly).toBe(true)
  expect(all('button').some(btn => btn.textContent?.trim() === en['workflow.bind'])).toBe(false)
  expect(find(en['workflow.revoke'])).toBeTruthy()
  expect(server.requests.some(req => req.method === 'GET' && req.path === `workflows/${KEY_1}?version=1`)).toBe(true)

  // Switch back to head v2 (re-query live select after version reload).
  await type(field<HTMLSelectElement>(en['workflow.version']), '2')
  expect(field<HTMLTextAreaElement>(en['workflow.yaml']).readOnly).toBe(false)

  // Changing only cap (without editing YAML textarea) preserves exact original CRLF YAML verbatim on Save!
  await click(find(en['workflow.cap.accept-edits'], '[role="tab"]'))
  const validateBtn = find(en['workflow.validate'])
  await act(async () => { validateBtn.click() })
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)) })
  expect(releaseValidate).toBeDefined()
  await act(async () => { releaseValidate!() })
  await settle()
  expect(text()).toContain(en['workflow.checkedTitle'])

  // Double-click Save sends only ONE PUT request with verbatim CRLF YAML while in-flight.
  const saveBtn = find(en['workflow.saveAction'])
  await act(async () => { saveBtn.click(); saveBtn.click() })
  expect(server.requests.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)).toHaveLength(1)
  expect((saveBtn as HTMLButtonElement).disabled).toBe(true)
  await act(async () => { releaseSave!() })
  await settle()
  const putReq = server.requests.find(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)!
  expect(putReq.body).toMatchObject({ yaml: v2Draft.yaml, cap: 'accept-edits', revision: 4 })

  // Editing YAML clears checked preview.
  await type(field<HTMLTextAreaElement>(en['workflow.yaml']), yamlOf('Edited'))
  expect(text()).not.toContain(en['workflow.checkedTitle'])

  // Missing workflow detail (valid UUID -> 404 workflowNotFound) shows not-found message.
  server.respondToWorkflow = undefined
  at({ page: 'workflows', id: MISSING_KEY })
  await remount(en)
  expect(text()).toContain(en['workflow.notFound'])

  // Host unreachable (empty 404 via server.down) shows host-not-running message.
  server.down = true
  await click(find(en['workflow.reload']))
  expect(text()).toContain(en.hostNotRunning)
})

it('freezes approval modal target against background changes, ignores late stale detail responses, and guards unsaved switches', async () => {
  const detailA1 = makeDetail({ key: KEY_1, id: 'wf-a', name: 'Workflow A', revision: 1, version: 1, status: 'pending' })
  const detailA2 = makeDetail(
    { key: KEY_1, id: 'wf-a', name: 'Workflow A v2', revision: 2, version: 2, status: 'pending' },
    { yaml: yamlOf('Workflow A v2') },
  )
  const detailB = makeDetail({ key: KEY_2, id: 'wf-b', name: 'Workflow B', revision: 1, version: 1, status: 'approved', approvedAt: '2026-09-22T00:00:00Z' })
  server.workflowDetails[KEY_1] = detailA1
  server.workflowDetails[KEY_2] = detailB

  let getCount = 0
  let releaseLateGet: (() => void) | undefined
  server.respondToWorkflow = async req => {
    if (req.method === 'GET' && req.path === `workflows/${KEY_1}`) {
      getCount++
      if (getCount === 3) {
        await new Promise<void>(resolve => { releaseLateGet = resolve })
        return { status: 200, body: detailA1 }
      }
    }
    return undefined
  }

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Open approval modal at v1/r1 -> frozen snapshot locks to detailA1 hashes & r1.
  await click(zh['workflow.approve'])
  // Backend advances to v2/r2 while modal is open.
  server.workflowDetails[KEY_1] = detailA2
  // Confirming still submits frozen v1/r1/HASH_1 (never silently approves v2!) -> real 409 conflict.
  await click(find(zh.confirm))
  expect(server.requests.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/approve`)?.body).toEqual({
    revision: 1, version: 1, sha256: detailA1.selected.sha256, specSha256: detailA1.selected.specSha256,
  })
  expect(text()).toContain(zh['workflow.conflict'])

  // Clicking "Load latest" adopts v2/r2 cleanly.
  await click(zh['workflow.loadLatest'])
  expect(text()).toContain('Workflow A v2')
  expect(text()).toContain(detailA2.selected.sha256)

  // Trigger a background poll (getCount === 3) that resolves late with stale r1 -> must NOT revert UI back to r1!
  await act(async () => { document.dispatchEvent(new Event('visibilitychange')) })
  await act(async () => { await new Promise(resolve => setTimeout(resolve, 0)) })
  expect(releaseLateGet).toBeDefined()
  await act(async () => { releaseLateGet!() })
  await settle()
  expect(text()).toContain(detailA2.selected.sha256)

  // Dirty draft prompts discard confirmation before switching to Workflow B.
  const unsaved = yamlOf('Unsaved')
  await type(field<HTMLTextAreaElement>(zh['workflow.yaml']), unsaved)
  await click('Workflow B')
  expect(document.querySelector('[role="dialog"]')?.textContent).toContain(zh['workflow.discardTitle'])
  await click(find(zh.cancel))
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe(unsaved)
  await click('Workflow B')
  await click(find(zh.confirm))
  expect(text()).toContain('wf-b')
})

it('preserves unsaved workflow drafts across tab switches and remounts, guards beforeunload, and never silently rebases when remote revision moves', async () => {
  const originalDetail = makeDetail({ key: KEY_1, id: 'draft-wf', name: 'Draft WF', revision: 2, version: 1, status: 'pending' })
  const latestDetail = makeDetail(
    { key: KEY_1, id: 'draft-wf', name: 'Server Latest', revision: 3, version: 2, status: 'pending' },
    { yaml: yamlOf('Server Latest') },
  )
  server.workflowDetails[KEY_1] = originalDetail

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  // Edit YAML and candidate model -> marks dirty and activates beforeunload guard.
  const localYaml = yamlOf('Unsaved Across Tabs')
  await type(field<HTMLTextAreaElement>(zh['workflow.yaml']), localYaml)
  await type(field<HTMLInputElement>(zh['workflow.candidateModel']), 'custom-model')

  const unloadEvent = new Event('beforeunload', { cancelable: true })
  window.dispatchEvent(unloadEvent)
  expect(unloadEvent.defaultPrevented).toBe(true)

  // Switch to Settings tab and back to Workflows tab -> draft survives without silent loss.
  await click(tab(zh['tab.settings']))
  await click(tab(zh['tab.workflows']))
  expect(text()).toContain(zh['workflow.unsavedTag'])

  await click('Draft WF')
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe(localYaml)
  expect(field<HTMLInputElement>(zh['workflow.candidateModel']).value).toBe('custom-model')
  expect(text()).toContain(zh['workflow.draftRestored'])

  // Switch away to Settings while another operator advances the server to revision 3, then return.
  await click(tab(zh['tab.settings']))
  server.workflowDetails[KEY_1] = latestDetail
  await click(tab(zh['tab.workflows']))
  await click('Server Latest')

  // Local draft is preserved AND conflict comparison card appears with latest server content.
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe(localYaml)
  expect(text()).toContain(zh['workflow.conflict'])
  expect(text()).toContain('Server Latest')

  // Remounting (page refresh) on the same workflow route still restores the draft and conflict without rebasing.
  await remount(zh)
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe(localYaml)
  expect(text()).toContain(zh['workflow.conflict'])

  // Saving directly without adopting the latest lock STILL sends stale revision 2 -> 409, never silently overwriting lock!
  await click(zh['workflow.saveAction'])
  const putsBeforeContinue = server.requests.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)
  expect(putsBeforeContinue).toHaveLength(1)
  expect(putsBeforeContinue[0]!.body).toMatchObject({ revision: 2, yaml: localYaml })
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe(localYaml)

  // Explicitly choose "Continue editing on latest" and then save -> submits revision 3 and clears stored draft.
  await click(zh['workflow.continueEditing'])
  await click(zh['workflow.saveAction'])
  const putsAfterContinue = server.requests.filter(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}`)
  expect(putsAfterContinue).toHaveLength(2)
  expect(putsAfterContinue[1]!.body).toMatchObject({ revision: 3, yaml: localYaml })
  expect(server.workflowDetails[KEY_1]!.workflow.revision).toBe(4)
  expect(all('.dt-wf-list-pane .dt-tag').map(el => el.textContent)).not.toContain(zh['workflow.unsavedTag'])
  expect(sessionStorage.getItem(`dsh-superagent/workflow-draft/${KEY_1}`)).toBeNull()

  const cleanUnload = new Event('beforeunload', { cancelable: true })
  window.dispatchEvent(cleanUnload)
  expect(cleanUnload.defaultPrevented).toBe(false)

  // New workflow draft also survives tab switch and remount, and can be resumed or discarded.
  await click(all('button').find(btn => btn.textContent?.trim() === zh['workflow.new'])!)
  await type(field<HTMLInputElement>(zh['workflow.id']), 'new-draft-flow')
  await type(field<HTMLTextAreaElement>(zh['workflow.yaml']), yamlOf('New Draft Flow'))
  await click(tab(zh['tab.settings']))
  await click(tab(zh['tab.workflows']))
  expect(text()).toContain(zh['workflow.createDraftBanner'])
  await click(zh['workflow.resumeDraft'])
  expect(field<HTMLInputElement>(zh['workflow.id']).value).toBe('new-draft-flow')
  expect(field<HTMLTextAreaElement>(zh['workflow.yaml']).value).toBe(yamlOf('New Draft Flow'))

  // Remount preserves the restored draft until explicitly discarded.
  await click(zh['workflow.backToList'])
  await click(find(zh.confirm))
  expect(text()).not.toContain(zh['workflow.createDraftBanner'])
})

it('allows revoking approval and unbinding source from summary when detail returns 409 corruptSnapshot', async () => {
  server.workflowDetails[KEY_1] = makeDetail({
    key: KEY_1,
    id: 'corrupt-wf',
    name: 'Corrupt WF',
    revision: 5,
    version: 2,
    status: 'approved',
    approvedAt: '2026-09-23T00:00:00Z',
    source: 'feishu',
  })

  server.respondToWorkflow = async req => {
    if (req.method === 'GET' && req.path === `workflows/${KEY_1}`) {
      return { status: 409, body: { error: 'Stored version is corrupt', code: 'corruptSnapshot' } }
    }
    if (req.method === 'POST' && req.path === `workflows/${KEY_1}/revoke`) {
      const current = server.workflowDetails[KEY_1]!
      const updated = { ...current.workflow, status: 'revoked' as const, revokedAt: '2026-09-24T00:00:00Z', revision: current.workflow.revision + 1 }
      server.workflowDetails[KEY_1] = { ...current, workflow: updated, selected: updated }
      return { status: 409, body: { error: 'Approval revoked; workflow version cannot be decoded', code: 'corruptSnapshot' } }
    }
    if (req.method === 'PUT' && req.path === `workflows/${KEY_1}/source`) {
      const current = server.workflowDetails[KEY_1]!
      const updated = { ...current.workflow, source: null, revision: current.workflow.revision + 1 }
      server.workflowDetails[KEY_1] = { ...current, workflow: updated, selected: updated }
      return { status: 409, body: { error: 'Source unbound; workflow version cannot be decoded', code: 'corruptSnapshot' } }
    }
    return undefined
  }

  at({ page: 'workflows', id: KEY_1 })
  await mount(zh)

  expect(text()).toContain(zh['workflow.error.corruptSnapshot'])
  expect(find(zh['workflow.revoke'])).toBeTruthy()
  expect(find(zh['workflow.unbind'])).toBeTruthy()

  // Revoke approval from the corruptSnapshot fallback view.
  await click(zh['workflow.revoke'])
  await click(find(zh.confirm))
  expect(server.requests.find(r => r.method === 'POST' && r.path === `workflows/${KEY_1}/revoke`)).toEqual({
    method: 'POST',
    path: `workflows/${KEY_1}/revoke`,
    body: { revision: 5, version: 2 },
  })
  expect(all('button').some(btn => btn.textContent?.trim() === zh['workflow.revoke'])).toBe(false)

  // Unbind source from the corruptSnapshot fallback view using updated revision 6.
  await click(zh['workflow.unbind'])
  await click(find(zh.confirm))
  expect(server.requests.find(r => r.method === 'PUT' && r.path === `workflows/${KEY_1}/source`)).toEqual({
    method: 'PUT',
    path: `workflows/${KEY_1}/source`,
    body: { revision: 6, source: null },
  })
  expect(all('button').some(btn => btn.textContent?.trim() === zh['workflow.unbind'])).toBe(false)
})
