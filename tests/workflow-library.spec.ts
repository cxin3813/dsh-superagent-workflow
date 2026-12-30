import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { DraftSchema, validateWorkflow, WorkflowLibrary } from '../src/app/workflow-library.ts'
import { sha256 } from '../src/executor/workflow/approval.ts'
import { approvalOf, INPUT_DRAFT as draft } from './fixtures/workflow.ts'

let directory: string, store: Store, library: WorkflowLibrary
beforeEach(() => {
  directory = mkdtempSync(join(tmpdir(), 'workflow-library-'))
  store = new Store(join(directory, 'state.sqlite'))
  library = new WorkflowLibrary(store, id => ['feishu', 'github'].includes(id))
})
afterEach(() => { store.close(); rmSync(directory, { recursive: true, force: true }) })

const revised = (yaml: string) => ({ ...draft, yaml })
const create = (id = 'default') => library.create({ id, ...draft })

it('validates raw UTF-8 YAML without storing it, preserving line endings and signing the exact execution scope', () => {
  const yaml = draft.yaml.replaceAll('\n', '\r\n')
  const withComment = `${yaml}# ${'好'.repeat(Math.floor((256 * 1024 - Buffer.byteLength(yaml) - 2) / 3))}`
  const exact = withComment.padEnd(withComment.length + 256 * 1024 - Buffer.byteLength(withComment), ' ')
  const checked = validateWorkflow(revised(exact))
  expect(checked).toMatchObject({ name: 'Request check', steps: 1, sha256: sha256(exact), specSha256: sha256(JSON.stringify(
    ['dsh-workflow-spec-v1', sha256(exact), 'read-only', [['dsh', 'p', 'm', null, []]]])) })
  expect(() => validateWorkflow(revised(exact + ' '))).toThrow(expect.objectContaining({
    code: 'invalidWorkflow', issues: [expect.objectContaining({ path: 'yaml', message: expect.stringContaining('262144') })],
  }))
  expect(DraftSchema.safeParse({ ...draft, candidates: [] }).success).toBe(false)
  expect(DraftSchema.safeParse({ ...draft, approvedAt: 'fake' }).success).toBe(false)
  for (const [yaml, path] of [
    ['format: [', 'yaml'],
    [draft.yaml.replace('next: done', 'next: unknown'), 'yaml.steps.0.next'],
    [draft.yaml.replace('mode: input', 'mode: collab'), 'yaml.steps.ask.mode'],
    [draft.yaml.replace('prompt: Proceed?', 'prompt: Proceed?\n    input: { allow_attachments: true }'), 'yaml.steps.ask.input.allow_attachments'],
  ]) {
    expect(() => library.create({ id: 'invalid', ...revised(yaml!) })).toThrow(expect.objectContaining({
      code: 'invalidWorkflow', issues: expect.arrayContaining([expect.objectContaining({ path })]),
    }))
  }
  expect(library.list()).toEqual({ items: [] })
  expect(validateWorkflow(revised(yaml)).sha256).not.toBe(validateWorkflow(draft).sha256)
  const saved = library.create({ id: 'crlf', ...revised(yaml) })
  expect(saved.draft.yaml).toBe(yaml)
})

it('pins YAML, permission, model, hints and candidate order per version; no-op writes keep approval and history', () => {
  const first = create('Special / id % 好')
  const key = first.workflow.key
  expect(first.selected.status).toBe('pending')
  expect(() => create(first.workflow.id)).toThrow(expect.objectContaining({ code: 'duplicateId' }))
  const approved = library.approve(key, approvalOf(first.workflow))
  expect(approved.workflow.revision).toBe(2)
  expect(approved.selected.approvedAt).toMatch(/^\d{4}-\d\d-\d\dT/)
  expect(library.save(key, { revision: 2, ...draft })).toEqual(approved)

  const a = draft.candidates[0]!, b = { ...a, route: { ...a.route, model: 'm2' } }
  const drafts = [
    { ...draft, cap: 'accept-edits' as const },
    { ...draft, cap: 'accept-edits' as const, candidates: [b] },
    { ...draft, cap: 'accept-edits' as const, candidates: [{ ...b, hints: ['review'] }] },
    { ...draft, cap: 'accept-edits' as const, candidates: [{ ...b, hints: ['review'] }, a] },
    { ...draft, cap: 'accept-edits' as const, candidates: [a, { ...b, hints: ['review'] }] },
    { ...draft, yaml: draft.yaml + '# comment' },
  ]
  let prior = approved
  for (const next of drafts) {
    const result = library.save(key, { ...next, revision: prior.workflow.revision })
    expect(result.workflow).toMatchObject({ revision: prior.workflow.revision + 1, version: prior.selected.version + 1, status: 'pending' })
    expect(result.selected.specSha256).not.toBe(prior.selected.specSha256)
    prior = result
  }
  expect(library.detail(key, 1)).toMatchObject({ selected: approved.selected, draft })
  const revoked = library.revoke(key, { revision: prior.workflow.revision, version: 1 })
  expect(revoked.selected).toMatchObject({ version: 1, status: 'revoked', approvedAt: approved.selected.approvedAt, revokedAt: expect.any(String) })
  const restored = library.approve(key, approvalOf({ ...revoked.workflow, ...revoked.selected }))
  expect(restored.selected).toMatchObject({ version: 1, status: 'approved', revokedAt: null })
  expect(restored.workflow.version).toBe(prior.workflow.version)
  expect(store.db.prepare('SELECT action FROM workflow_approvals ORDER BY revision').all()).toEqual([
    { action: 'approve' }, { action: 'revoke' }, { action: 'approve' },
  ])
})

it('leaves drift visible, permits revocation without rewriting evidence, and isolates invalid records', () => {
  const row = create().workflow
  const healthy = create('other').workflow
  const { workflow } = library.approve(row.key, approvalOf(row))
  store.db.prepare("UPDATE workflow_versions SET yaml = yaml || '# change' WHERE key = ?").run(row.key)
  const drifted = library.detail(row.key)
  expect(drifted).toMatchObject({ selected: { status: 'drifted', sha256: workflow.sha256 }, issues: [{ path: 'sha256' }] })
  expect(() => library.approve(row.key, approvalOf(workflow))).toThrow(expect.objectContaining({ code: 'hashMismatch' }))
  expect(library.revoke(row.key, { revision: workflow.revision, version: 1 }).selected).toMatchObject({ status: 'drifted', revokedAt: expect.any(String) })

  store.db.prepare("UPDATE workflow_versions SET candidates = '{}' WHERE key = ?").run(row.key)
  expect(library.list().items).toMatchObject([{ key: row.key, status: 'invalid' }, { key: healthy.key, status: 'pending' }])
  expect(() => library.detail(row.key)).toThrow(expect.objectContaining({ code: 'corruptSnapshot', issues: [{ path: 'candidates', message: expect.any(String) }] }))
  expect(library.detail(healthy.key).draft).toEqual(draft)
})

it('imports an intact catalog atomically; a failure leaves no partial entries or marker', () => {
  const original = { ...draft, id: 'first', source: 'feishu' }
  const broken = { ...draft, id: 'second', source: 'github', yaml: '%' }
  const path = join(directory, 'workflows.json')
  writeFileSync(path, JSON.stringify([original, broken]))
  expect(() => library.importCatalog(directory)).toThrow(/workflows.json\[1\].*yaml/)
  expect(store.db.prepare('SELECT * FROM workflow_catalog_import').all()).toEqual([])
  expect(library.list().items).toEqual([])
  writeFileSync(path, JSON.stringify([original, { ...broken, yaml: draft.yaml }]))
  library.importCatalog(directory)
  expect(library.list().items).toMatchObject([
    { id: 'first', source: 'feishu', origin: 'catalog', status: 'pending' },
    { id: 'second', source: 'github', origin: 'catalog', status: 'pending' },
  ])
  writeFileSync(path, 'bad json')
  library.importCatalog(directory)
  expect(store.db.prepare('SELECT result FROM workflow_catalog_import').get()).toEqual({ result: 'imported' })
})
