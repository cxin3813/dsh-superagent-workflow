/** Versioned workflow definitions and their panel-only approval and source routing policy. */
import { randomUUID } from 'node:crypto'
import { z } from 'zod'
import { capabilityIssue, readWorkflowCatalog, serializePlan, WorkflowExecution, WorkflowId, type Plan } from '../executor/workflow/contracts.ts'
import { refused, sha256, WorkflowLibraryError, type WorkflowIssue } from '../executor/workflow/approval.ts'
import { parseWorkflowYaml } from '../workflow/schema.ts'
import type { Store } from './store.ts'

export const DraftSchema = z.strictObject({ yaml: z.string(), ...WorkflowExecution })
export const CreateWorkflow = DraftSchema.extend({ id: WorkflowId })
export const WorkflowLock = z.strictObject({ revision: z.int().nonnegative() })
export const SaveWorkflow = DraftSchema.extend(WorkflowLock.shape)
export const WorkflowKey = z.uuid()
const version = z.int().positive()
const digest = z.string().regex(/^[0-9a-f]{64}$/)
export const WorkflowQuery = z.strictObject({
  version: z.string().regex(/^[1-9][0-9]*$/).transform(Number).pipe(version).optional(),
})
export const RevokeWorkflow = WorkflowLock.extend({ version })
export const ApproveWorkflow = RevokeWorkflow.extend({ sha256: digest, specSha256: digest })
export const BindWorkflow = WorkflowLock.extend({ source: WorkflowId.nullable() })

export type Draft = z.infer<typeof DraftSchema>
export interface Checked { name: string; description: string; steps: number; sha256: string; specSha256: string }
export interface VersionInfo {
  version: number
  name: string
  sha256: string
  specSha256: string
  status: 'pending' | 'approved' | 'revoked' | 'drifted' | 'invalid'
  approvedAt: string | null
  revokedAt: string | null
}
export interface Summary extends VersionInfo {
  key: string
  id: string
  revision: number
  source: string | null
  origin: 'panel' | 'catalog'
}
export interface Detail {
  workflow: Summary
  selected: VersionInfo
  draft: Draft
  versions: VersionInfo[]
  issues: WorkflowIssue[]
}
type Entry = Pick<Summary, 'key' | 'id' | 'revision' | 'source' | 'origin'> & { head_version: number; deleted_at: string | null }
type Compiled = Checked & { definition: Plan['definition'] }
interface Inspection { info: VersionInfo; issues: WorkflowIssue[]; draft?: Draft; compiled?: Compiled }

export function workflowIssues(error: z.ZodError, prefix?: string): WorkflowIssue[] {
  return error.issues.flatMap(issue => {
    const path = [...prefix ? [prefix] : [], ...issue.path].join('.')
    if (issue.code === 'unrecognized_keys') return issue.keys.map(key => ({
      path: [path, key].filter(Boolean).join('.'), message: 'Unknown field',
    }))
    return [{ path, message: issue.message }]
  })
}
function invalid(issues: WorkflowIssue[]): never {
  throw new WorkflowLibraryError(400, 'invalidWorkflow', 'Invalid workflow', issues)
}
function compileDraft(draft: Draft): Compiled {
  let definition: Plan['definition']
  try { definition = parseWorkflowYaml(draft.yaml) }
  catch (error) {
    if (error instanceof z.ZodError) invalid(workflowIssues(error, 'yaml'))
    if (error instanceof SyntaxError) invalid([{ path: 'yaml', message: error.message }])
    throw error
  }
  const unsupported = capabilityIssue(definition)
  if (unsupported) invalid([{ path: `yaml.${unsupported}`, message: 'Not supported by the workflow executor' }])
  const content = sha256(draft.yaml)
  const spec = sha256(JSON.stringify(['dsh-workflow-spec-v1', content, draft.cap, draft.candidates.map(({ agent, route, hints }) =>
    [agent, route.provider, route.model, route.reasoningEffort ?? null, hints])]))
  return { definition, name: definition.definition.name, description: definition.definition.description,
    steps: definition.nodes.size, sha256: content, specSha256: spec }
}
export function validateWorkflow(draft: Draft): Checked {
  const { definition: _definition, ...checked } = compileDraft(draft)
  return checked
}

const missing = () => new WorkflowLibraryError(404, 'workflowNotFound', 'Workflow or version not found')
const matches = (a: Pick<Checked, 'sha256' | 'specSha256'>, b: Pick<Checked, 'sha256' | 'specSha256'>) =>
  a.sha256 === b.sha256 && a.specSha256 === b.specSha256

/** Owns workflow library writes; keeps immutable versions, approval history and routing in the shared Store transaction. */
export class WorkflowLibrary {
  constructor(
    private readonly store: Store,
    private readonly sourceExists: (id: string) => boolean,
    private readonly revoked: (key: string, version: number) => void = () => {},
  ) {}
  private get db() { return this.store.db }

  importCatalog(stateDir: string): void {
    if (this.db.prepare('SELECT 1 FROM workflow_catalog_import WHERE id = 1').get()) return
    const entries = readWorkflowCatalog(stateDir)
    this.store.atomic(() => {
      for (const [index, { id, source, ...draft }] of (entries ?? []).entries()) {
        try { this.createEntry(id, draft, 'catalog', source) }
        catch (error) {
          if (!(error instanceof WorkflowLibraryError)) throw error
          const detail = error.issues?.map(issue => `${issue.path}: ${issue.message}`).join('; ') ?? error.message
          throw new Error(`workflows.json[${index}] (id="${id}"): ${detail}`, { cause: error })
        }
      }
      this.db.prepare('INSERT INTO workflow_catalog_import VALUES (1, ?, ?)').run(entries ? 'imported' : 'absent', new Date().toISOString())
    })
  }

  list(): { items: Summary[] } {
    const rows = this.db.prepare('SELECT * FROM workflow_library WHERE deleted_at IS NULL ORDER BY id, key').all() as unknown as Entry[]
    return { items: rows.map(row => this.summary(row, this.inspect(row.key, row.head_version).info)) }
  }
  detail(key: string, version?: number): Detail {
    const entry = this.entry(key)
    const head = this.inspect(key, entry.head_version)
    const selected = version === undefined || version === entry.head_version ? head : this.inspect(key, version)
    if (!selected.draft) throw new WorkflowLibraryError(409, 'corruptSnapshot',
      `Workflow "${entry.id}" v${selected.info.version} cannot be decoded`, selected.issues)
    const versions = this.db.prepare('SELECT version FROM workflow_versions WHERE key = ? ORDER BY version DESC').all(key)
      .map(row => row.version === head.info.version ? head.info : row.version === selected.info.version ? selected.info : this.inspect(key, Number(row.version)).info)
    return { workflow: this.summary(entry, head.info), selected: selected.info, draft: selected.draft, versions, issues: selected.issues }
  }
  create({ id, ...draft }: z.infer<typeof CreateWorkflow>): Detail {
    return this.store.atomic(() => this.detail(this.createEntry(id, draft, 'panel', null)))
  }
  save(key: string, { revision, ...draft }: z.infer<typeof SaveWorkflow>): Detail {
    return this.store.atomic(() => {
      const entry = this.locked(key, revision)
      const checked = compileDraft(draft)
      const head = this.inspect(key, entry.head_version)
      if (head.compiled && head.info.status !== 'drifted' && matches(checked, head.info)) return this.detail(key)
      const version = entry.head_version + 1
      this.bump(entry, { head: version })
      this.insertVersion(key, version, draft, checked)
      return this.detail(key)
    })
  }
  approve(key: string, request: z.infer<typeof ApproveWorkflow>): Detail {
    return this.store.atomic(() => {
      const entry = this.locked(key, request.revision)
      const { info, issues } = this.inspect(key, request.version)
      if (info.status === 'invalid') throw new WorkflowLibraryError(409, 'corruptSnapshot', 'Cannot approve an invalid workflow version', issues)
      if (info.status === 'drifted' || !matches(info, request)) throw refused('hashMismatch', 'Workflow approval hashes do not match the saved version')
      if (info.status === 'approved') throw new WorkflowLibraryError(409, 'approvalConflict', 'Workflow version is already approved')
      this.record(entry, info, 'approve')
      return this.detail(key, info.version)
    })
  }
  revoke(key: string, { revision, version }: z.infer<typeof RevokeWorkflow>): Detail {
    const result = this.store.atomic(() => {
      const entry = this.locked(key, revision)
      const { info, draft, issues } = this.inspect(key, version)
      if (!info.approvedAt || info.revokedAt) throw new WorkflowLibraryError(409, 'approvalConflict', 'Workflow version has no approval to revoke')
      this.record(entry, info, 'revoke')
      this.store.afterCommit(() => this.revoked(key, version))
      // Revocation must commit even when this version cannot be decoded. A damaged draft cannot be returned to the editor.
      if (!draft) return new WorkflowLibraryError(409, 'corruptSnapshot', 'Approval revoked; workflow version cannot be decoded', issues)
      return this.detail(key, version)
    })
    if (result instanceof WorkflowLibraryError) throw result
    return result
  }
  bindSource(key: string, { revision, source }: z.infer<typeof BindWorkflow>): Detail {
    const result = this.store.atomic(() => {
      const entry = this.locked(key, revision)
      if (source !== entry.source) {
        if (source !== null) {
          if (!this.sourceExists(source)) throw new WorkflowLibraryError(404, 'sourceNotFound', 'Source not found')
          this.checkSource(source)
          this.authorized(entry, entry.head_version)
        }
        this.bump(entry, { source })
      }
      try { return this.detail(key) }
      catch (error) {
        if (source === null && entry.source !== null && error instanceof WorkflowLibraryError && error.code === 'corruptSnapshot') {
          return new WorkflowLibraryError(409, 'corruptSnapshot', 'Source unbound; workflow version cannot be decoded', error.issues)
        }
        throw error
      }
    })
    if (result instanceof WorkflowLibraryError) throw result
    return result
  }
  delete(key: string, { revision }: z.infer<typeof WorkflowLock>): { deleted: true } {
    return this.store.atomic(() => {
      const entry = this.locked(key, revision)
      const active = this.db.prepare(`SELECT 1 FROM workflow_ticket_proofs p JOIN ticket t ON t.id = p.ticket_id
        WHERE p.kind = 'library' AND p.key = ? AND t.open = 1 LIMIT 1`).get(key)
      if (entry.source !== null || active) throw new WorkflowLibraryError(409, 'workflowInUse', 'Workflow still has a source or an open ticket')
      this.bump(entry, { deleted: new Date().toISOString() })
      return { deleted: true }
    })
  }

  /** Snapshot the approved head when a source is occupied. Only a truly unbound source uses the ordinary worker. */
  prepareTicket(ticketId: string, source: string): void {
    const entry = this.db.prepare('SELECT * FROM workflow_library WHERE source = ? AND deleted_at IS NULL').get(source) as unknown as Entry | undefined
    if (!entry) return
    const { info, compiled, draft } = this.authorized(entry, entry.head_version)
    const plan = { id: entry.id, source, cap: draft.cap, candidates: draft.candidates, definition: compiled.definition }
    this.store.workflows.bind(ticketId, plan, { key: entry.key, version: info.version, sha256: info.sha256, specSha256: info.specSha256 })
  }

  /** Verify the fixed version rather than resolving the ticket's source against today's binding. */
  assertStartable(ticketId: string): void {
    const snapshot = this.store.workflows.verifiedSnapshot(ticketId)
    if (!snapshot) return
    const { plan, proof } = snapshot
    const ticket = this.store.tickets.get(ticketId)
    const source = ticket && this.store.triggers.get(ticket.origin.triggerId)?.source
    if (source !== plan.source) throw refused('corruptSnapshot', `Workflow "${plan.id}" ticket ${ticketId}: snapshot source does not match its trigger`)
    if (!proof) return
    const entry = this.find(proof.key)
    if (!entry || entry.id !== plan.id) throw refused('corruptSnapshot', `Workflow "${plan.id}" v${proof.version}: library reference does not match the snapshot`)
    if (entry.deleted_at) throw refused('notApproved', `Workflow "${entry.id}" v${proof.version} was deleted`)
    const { info, draft, compiled } = this.authorized(entry, proof.version)
    if (!matches(info, proof) || serializePlan(plan) !== serializePlan({
      id: entry.id, source, cap: draft.cap, candidates: draft.candidates, definition: compiled.definition,
    })) throw refused('hashMismatch', `Workflow "${entry.id}" v${proof.version}: snapshot approval hashes do not match`)
  }

  private find(key: string): Entry | undefined {
    return this.db.prepare('SELECT * FROM workflow_library WHERE key = ?').get(key) as unknown as Entry | undefined
  }
  private entry(key: string): Entry {
    const entry = this.find(key)
    if (!entry || entry.deleted_at !== null) throw missing()
    return entry
  }
  private locked(key: string, revision: number): Entry {
    const entry = this.entry(key)
    if (entry.revision !== revision) this.conflict(entry)
    return entry
  }
  private conflict(entry: Entry): never {
    throw new WorkflowLibraryError(409, 'revisionConflict', 'Workflow revision conflict', undefined, entry.revision)
  }
  private bump(entry: Entry, patch: { head?: number; source?: string | null; deleted?: string } = {}): void {
    const result = this.db.prepare(`UPDATE workflow_library SET revision = revision + 1, head_version = ?, source = ?, deleted_at = ?
      WHERE key = ? AND revision = ? AND deleted_at IS NULL`)
      .run(patch.head ?? entry.head_version, patch.source === undefined ? entry.source : patch.source, patch.deleted ?? null, entry.key, entry.revision)
    if (result.changes !== 1) this.conflict(this.entry(entry.key))
  }
  private checkSource(source: string): void {
    if (this.db.prepare('SELECT 1 FROM workflow_library WHERE source = ?').get(source)) {
      throw new WorkflowLibraryError(409, 'sourceInUse', `Source "${source}" already has a workflow`)
    }
  }
  private createEntry(id: string, draft: Draft, origin: Summary['origin'], source: string | null): string {
    if (this.db.prepare('SELECT 1 FROM workflow_library WHERE id = ? AND deleted_at IS NULL').get(id)) {
      throw new WorkflowLibraryError(409, 'duplicateId', `Workflow "${id}" already exists`)
    }
    if (source !== null) this.checkSource(source)
    const checked = compileDraft(draft)
    const key = randomUUID()
    this.db.prepare('INSERT INTO workflow_library(key, id, revision, head_version, source, origin) VALUES (?, ?, 1, 1, ?, ?)')
      .run(key, id, source, origin)
    this.insertVersion(key, 1, draft, checked)
    return key
  }
  private insertVersion(key: string, version: number, draft: Draft, checked: Checked): void {
    this.db.prepare(`INSERT INTO workflow_versions(key, version, yaml, cap, candidates, name, sha256, spec_sha256, created_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(key, version, draft.yaml, draft.cap, JSON.stringify(draft.candidates),
      checked.name, checked.sha256, checked.specSha256, new Date().toISOString())
  }
  private record(entry: Entry, info: VersionInfo, action: 'approve' | 'revoke'): void {
    this.bump(entry)
    this.db.prepare('INSERT INTO workflow_approvals VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run(entry.key, info.version, entry.revision + 1, action, info.sha256, info.specSha256, new Date().toISOString())
  }
  private summary({ key, id, revision, source, origin }: Entry, info: VersionInfo): Summary {
    return { key, id, revision, source, origin, ...info }
  }
  private inspect(key: string, version: number): Inspection {
    const row = this.db.prepare('SELECT * FROM workflow_versions WHERE key = ? AND version = ?').get(key, version)
    if (!row) throw missing()
    const last = this.db.prepare('SELECT * FROM workflow_approvals WHERE key = ? AND version = ? ORDER BY revision DESC LIMIT 1').get(key, version)
    const approved = last?.action === 'revoke'
      ? this.db.prepare("SELECT at FROM workflow_approvals WHERE key = ? AND version = ? AND action = 'approve' ORDER BY revision DESC LIMIT 1").get(key, version)
      : last
    const info: VersionInfo = {
      version, name: String(row.name), sha256: String(row.sha256), specSha256: String(row.spec_sha256),
      status: last?.action === 'approve' ? 'approved' : last ? 'revoked' : 'pending',
      approvedAt: approved ? String(approved.at) : null, revokedAt: last?.action === 'revoke' ? String(last.at) : null,
    }
    let candidates: unknown
    try { candidates = JSON.parse(String(row.candidates)) }
    catch { return { info: { ...info, status: 'invalid' }, issues: [{ path: 'candidates', message: 'Stored candidates are not JSON' }] } }
    const parsed = DraftSchema.safeParse({ yaml: row.yaml, cap: row.cap, candidates })
    if (!parsed.success) return { info: { ...info, status: 'invalid' }, issues: workflowIssues(parsed.error) }
    const draft = parsed.data
    let compiled: Compiled
    try { compiled = compileDraft(draft) }
    catch (error) {
      if (!(error instanceof WorkflowLibraryError)) throw error
      return { draft, info: { ...info, status: 'invalid' }, issues: error.issues ?? [] }
    }
    if (!matches(info, compiled) || info.name !== compiled.name || (last?.action === 'approve'
      && !matches(info, { sha256: String(last.sha256), specSha256: String(last.spec_sha256) }))) {
      return { draft, compiled, info: { ...info, status: 'drifted' }, issues: [{ path: 'sha256', message: 'Stored content or approval does not match the version' }] }
    }
    return { draft, compiled, info, issues: [] }
  }
  private authorized(entry: Entry, version: number): Inspection & { compiled: Compiled; draft: Draft } {
    const label = `Workflow "${entry.id}" v${version}`
    let inspected: Inspection
    try { inspected = this.inspect(entry.key, version) }
    catch (error) {
      if (!(error instanceof WorkflowLibraryError) || error.code !== 'workflowNotFound') throw error
      throw refused('corruptSnapshot', `${label}: stored version is missing`)
    }
    const { info, compiled, draft } = inspected
    if (info.status === 'drifted') throw refused('hashMismatch', `${label}: workflow content or approval hash mismatch`)
    if (!compiled || !draft) throw refused('corruptSnapshot', `${label}: stored workflow version is invalid`)
    if (info.status !== 'approved') throw refused('notApproved', `${label} is ${info.status === 'revoked' ? 'revoked' : 'not approved'}`)
    return { ...inspected, compiled, draft }
  }
}
