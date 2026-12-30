/** Workflow library management page: list, YAML & candidate editor, validation, hash-bound approval/revocation, source binding, and 409 conflict handling. */
import { useEffect, useId, useRef, useState, type FormEvent } from 'react'
import { ApiError, usePoll, type ModelCatalog, type SourceStatusRow, type WorkflowCandidate, type WorkflowChecked, type WorkflowDetail,
  type WorkflowDraft, type WorkflowIssue, type WorkflowSummary, type WorkflowVersionInfo } from './api.ts'
import { Button, Dot, Icon, Input, Modal, SegmentedControl, Tag, type DotState, type TagTone } from './controls.tsx'
import type { DshSuperagentKey } from './locales.ts'
import { usePanel, usePanelData } from './provider.tsx'
import { localized, valueLabel, workflowErrorText, type T } from './text.ts'
import { Hint, KeyValues, LoadState, Section, When } from './widgets.tsx'

type Status = WorkflowVersionInfo['status']
type Cap = WorkflowDraft['cap']

interface EditableCandidate {
  provider: string
  model: string
  reasoningEffort: string
  hintsText: string
}

interface EditorDraft {
  id: string
  yaml: string
  cap: Cap
  candidates: EditableCandidate[]
}

interface Baseline {
  revision: number
  version: number
  draft: EditorDraft
}

interface FrozenApproval {
  key: string
  id: string
  revision: number
  version: number
  sha256: string
  specSha256: string
  cap: Cap
  candidates: WorkflowCandidate[]
}

interface FrozenRevoke {
  key: string
  id: string
  revision: number
  version: number
}

interface FrozenUnbind {
  key: string
  id: string
  revision: number
  source: string
}

interface FrozenDelete {
  key: string
  id: string
  revision: number
}

const BLANK_CANDIDATE = (): EditableCandidate => ({ provider: '', model: '', reasoningEffort: '', hintsText: '' })
const BLANK_DRAFT = (): EditorDraft => ({ id: '', yaml: '', cap: 'read-only', candidates: [BLANK_CANDIDATE()] })
const DRAFT_KEY_PREFIX = 'dsh-superagent/workflow-draft/'
const CREATE_DRAFT_KEY = `${DRAFT_KEY_PREFIX}__new__`
const detailDraftKey = (workflowKey: string): string => `${DRAFT_KEY_PREFIX}${workflowKey}`

interface StoredDetailDraft {
  baseRevision: number
  baseVersion: number
  baseDraft: EditorDraft
  draft: EditorDraft
}

function isEditableCandidate(value: unknown): value is EditableCandidate {
  if (!value || typeof value !== 'object') return false
  const row = value as Partial<EditableCandidate>
  return typeof row.provider === 'string' && typeof row.model === 'string'
    && typeof row.reasoningEffort === 'string' && typeof row.hintsText === 'string'
}

function isEditorDraft(value: unknown): value is EditorDraft {
  if (!value || typeof value !== 'object') return false
  const item = value as Partial<EditorDraft>
  return typeof item.id === 'string' && typeof item.yaml === 'string'
    && (item.cap === 'read-only' || item.cap === 'accept-edits')
    && Array.isArray(item.candidates) && item.candidates.length > 0
    && item.candidates.every(isEditableCandidate)
}

function readStoredDetailDraft(workflowKey: string): StoredDetailDraft | undefined {
  try {
    const raw = JSON.parse(sessionStorage.getItem(detailDraftKey(workflowKey)) ?? 'null') as Partial<StoredDetailDraft> | null
    if (!raw || !Number.isInteger(raw.baseRevision) || !Number.isInteger(raw.baseVersion)
      || !isEditorDraft(raw.baseDraft) || !isEditorDraft(raw.draft)) return undefined
    return sameDraft(raw.baseDraft, raw.draft) ? undefined : raw as StoredDetailDraft
  } catch {
    return undefined
  }
}

function writeStoredDetailDraft(workflowKey: string, value: StoredDetailDraft | undefined): boolean {
  try {
    const key = detailDraftKey(workflowKey)
    const had = sessionStorage.getItem(key) !== null
    const keep = !!value && !sameDraft(value.baseDraft, value.draft)
    if (keep) sessionStorage.setItem(key, JSON.stringify(value))
    else sessionStorage.removeItem(key)
    return had !== keep
  } catch {
    // Session draft persistence is best-effort; in-memory editing remains functional.
    return false
  }
}

function readStoredCreateDraft(): EditorDraft | undefined {
  try {
    const raw = JSON.parse(sessionStorage.getItem(CREATE_DRAFT_KEY) ?? 'null') as { draft?: unknown } | null
    if (!raw || !isEditorDraft(raw.draft)) return undefined
    return sameDraft(raw.draft, BLANK_DRAFT()) ? undefined : raw.draft
  } catch {
    return undefined
  }
}

function writeStoredCreateDraft(draft: EditorDraft | undefined): void {
  try {
    if (draft && !sameDraft(draft, BLANK_DRAFT())) sessionStorage.setItem(CREATE_DRAFT_KEY, JSON.stringify({ draft }))
    else sessionStorage.removeItem(CREATE_DRAFT_KEY)
  } catch {
    // Session draft persistence is best-effort; in-memory editing remains functional.
  }
}

function fromCandidates(candidates: readonly WorkflowCandidate[]): EditableCandidate[] {
  if (candidates.length === 0) return [BLANK_CANDIDATE()]
  return candidates.map(item => ({
    provider: item.route.provider,
    model: item.route.model,
    reasoningEffort: item.route.reasoningEffort ?? '',
    hintsText: item.hints.join(', '),
  }))
}

function toCandidates(rows: readonly EditableCandidate[]): WorkflowCandidate[] {
  return rows.map(row => ({
    agent: 'dsh' as const,
    route: {
      provider: row.provider,
      model: row.model,
      ...row.reasoningEffort.trim() ? { reasoningEffort: row.reasoningEffort.trim() } : {},
    },
    hints: row.hintsText.split(',').map(item => item.trim()).filter(Boolean),
  }))
}

function toWorkflowDraft(draft: EditorDraft): WorkflowDraft {
  return { yaml: draft.yaml, cap: draft.cap, candidates: toCandidates(draft.candidates) }
}

function fromDetailDraft(id: string, draft: WorkflowDraft): EditorDraft {
  return { id, yaml: draft.yaml, cap: draft.cap, candidates: fromCandidates(draft.candidates) }
}

function sameDraft(a: EditorDraft, b: EditorDraft): boolean {
  return a.id === b.id && a.yaml === b.yaml && a.cap === b.cap
    && a.candidates.length === b.candidates.length
    && a.candidates.every((item, index) => {
      const other = b.candidates[index]!
      return item.provider === other.provider && item.model === other.model
        && item.reasoningEffort === other.reasoningEffort && item.hintsText === other.hintsText
    })
}

function statusMeta(status: Status): { tone: TagTone; dot: DotState } {
  switch (status) {
    case 'approved': return { tone: 'success', dot: 'done' }
    case 'pending': return { tone: 'warning', dot: 'warning' }
    case 'revoked': return { tone: 'neutral', dot: 'idle' }
    case 'drifted': case 'invalid': return { tone: 'danger', dot: 'error' }
  }
}

const statusLabel = (t: T, status: Status): string => t(`workflow.status.${status}` as DshSuperagentKey)
const capLabel = (t: T, cap: Cap): string => t(`workflow.cap.${cap}` as DshSuperagentKey)

function sourceTitle(t: T, sources: readonly SourceStatusRow[] | undefined, sourceId: string): string {
  const found = sources?.find(item => item.id === sourceId)
  return found ? localized(t, found.title) : valueLabel(t, 'source', sourceId)
}

function formatCandidate(candidate: WorkflowCandidate): string {
  const model = `${candidate.route.provider} / ${candidate.route.model}${candidate.route.reasoningEffort ? ` · ${candidate.route.reasoningEffort}` : ''}`
  return candidate.hints.length > 0 ? `${model} [${candidate.hints.join(', ')}]` : model
}

function focusPathFor(path: string): string {
  if (path === 'id') return 'id'
  if (path === 'yaml' || path.startsWith('yaml.')) return 'yaml'
  if (path === 'cap') return 'cap'
  const candidateMatch = /^candidates\.(\d+)(?:\.(route\.(provider|model|reasoningEffort)|hints))?/.exec(path)
  if (candidateMatch) {
    const index = candidateMatch[1]!
    const field = candidateMatch[2]
    if (field === 'route.model') return `candidates.${index}.route.model`
    if (field === 'route.reasoningEffort') return `candidates.${index}.route.reasoningEffort`
    if (field === 'hints') return `candidates.${index}.hints`
    return `candidates.${index}.route.provider`
  }
  if (path === 'candidates') return 'candidates.0.route.provider'
  return 'yaml'
}

function issuesFor(issues: readonly WorkflowIssue[], predicate: (path: string) => boolean): WorkflowIssue[] {
  return issues.filter(issue => predicate(issue.path))
}

function IssueList({ issues }: { issues: readonly WorkflowIssue[] }) {
  const { t } = usePanel()
  if (issues.length === 0) return null
  return <ul className="dt-wf-issues" role="alert">
    {issues.map((issue, index) => <li key={`${issue.path}-${index}`}>{t('workflow.issue', { path: issue.path, message: issue.message })}</li>)}
  </ul>
}

interface CandidateEditorProps {
  candidates: readonly EditableCandidate[]
  catalog?: ModelCatalog
  readOnly: boolean
  issues: readonly WorkflowIssue[]
  onChange: (next: EditableCandidate[]) => void
}

function CandidateEditor({ candidates, catalog, readOnly, issues, onChange }: CandidateEditorProps) {
  const { t } = usePanel()
  const baseId = useId()
  const update = (index: number, patch: Partial<EditableCandidate>) =>
    onChange(candidates.map((item, at) => at === index ? { ...item, ...patch } : item))
  const move = (index: number, delta: -1 | 1) => {
    const target = index + delta
    if (target < 0 || target >= candidates.length) return
    const next = [...candidates]
    const [picked] = next.splice(index, 1)
    next.splice(target, 0, picked!)
    onChange(next)
  }
  const remove = (index: number) => {
    if (candidates.length <= 1) return
    onChange(candidates.filter((_, at) => at !== index))
  }
  const rootIssues = issuesFor(issues, path => path === 'candidates')

  return <div className="dt-field">
    <div className="dt-subhead">
      <span className="dt-field-head">{t('workflow.candidates')}<span className="dt-count">{candidates.length}</span></span>
      {!readOnly && <Button variant="ghost" size="sm" icon={<Icon name="plus" />}
        onClick={() => onChange([...candidates, BLANK_CANDIDATE()])}>{t('workflow.candidateAdd')}</Button>}
    </div>
    <IssueList issues={rootIssues} />
    <ul className="dt-wf-candidates">
      {candidates.map((candidate, index) => {
        const models = catalog?.groups.find(group => group.id === candidate.provider.trim())?.models ?? []
        const efforts = models.find(model => model.id === candidate.model.trim())?.reasoning?.efforts ?? []
        const rowIssues = issuesFor(issues, path => path === `candidates.${index}` || path.startsWith(`candidates.${index}.`))
        const providerId = `${baseId}-p-${index}`
        const modelId = `${baseId}-m-${index}`
        const effortId = `${baseId}-e-${index}`
        const hintsId = `${baseId}-h-${index}`
        return <li key={index} className="dt-wf-candidate">
          <div className="dt-wf-candidate-head">
            <span className="dt-hint dt-mono">#{index + 1} · dsh</span>
            {!readOnly && <span className="dt-subhead-actions">
              <Button variant="ghost" size="sm" icon={<Icon name="chevron-up" size={14} />} disabled={index === 0}
                aria-label={t('workflow.candidateMoveUp', { index: index + 1 })} onClick={() => move(index, -1)} />
              <Button variant="ghost" size="sm" icon={<Icon name="chevron-down" size={14} />} disabled={index === candidates.length - 1}
                aria-label={t('workflow.candidateMoveDown', { index: index + 1 })} onClick={() => move(index, 1)} />
              <Button variant="ghost" size="sm" icon={<Icon name="trash" size={14} />} disabled={candidates.length <= 1}
                aria-label={t('workflow.candidateRemove', { index: index + 1 })} onClick={() => remove(index)} />
            </span>}
          </div>
          <div className="dt-grid3">
            <div className="dt-field">
              <span className="dt-field-head"><label htmlFor={providerId}>{t('workflow.candidateProvider')}</label></span>
              <Input id={providerId} list={`${baseId}-providers`} spellCheck={false} disabled={readOnly}
                data-wf-path={`candidates.${index}.route.provider`}
                placeholder={t('workflow.candidateProviderPlaceholder')} value={candidate.provider}
                onChange={event => update(index, { provider: event.target.value })} />
            </div>
            <div className="dt-field">
              <span className="dt-field-head"><label htmlFor={modelId}>{t('workflow.candidateModel')}</label></span>
              <Input id={modelId} list={`${baseId}-models-${index}`} spellCheck={false} disabled={readOnly}
                data-wf-path={`candidates.${index}.route.model`}
                placeholder={t('workflow.candidateModelPlaceholder')} value={candidate.model}
                onChange={event => update(index, { model: event.target.value })} />
            </div>
            <div className="dt-field">
              <span className="dt-field-head"><label htmlFor={effortId}>{t('workflow.candidateEffort')}</label></span>
              <Input id={effortId} list={`${baseId}-efforts-${index}`} spellCheck={false} disabled={readOnly}
                data-wf-path={`candidates.${index}.route.reasoningEffort`}
                placeholder={t('workflow.candidateEffortPlaceholder')} value={candidate.reasoningEffort}
                onChange={event => update(index, { reasoningEffort: event.target.value })} />
            </div>
          </div>
          <div className="dt-field">
            <span className="dt-field-head"><label htmlFor={hintsId}>{t('workflow.candidateHints')}</label></span>
            <Input id={hintsId} spellCheck={false} disabled={readOnly}
              data-wf-path={`candidates.${index}.hints`}
              placeholder={t('workflow.candidateHintsPlaceholder')} value={candidate.hintsText}
              onChange={event => update(index, { hintsText: event.target.value })} />
          </div>
          <datalist id={`${baseId}-models-${index}`}>{models.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</datalist>
          <datalist id={`${baseId}-efforts-${index}`}>{efforts.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</datalist>
          <IssueList issues={rowIssues} />
        </li>
      })}
    </ul>
    <datalist id={`${baseId}-providers`}>{catalog?.groups.map(group => <option key={group.id} value={group.id}>{group.name}</option>)}</datalist>
  </div>
}

interface EditorFormProps {
  creating: boolean
  draft: EditorDraft
  readOnly: boolean
  busy: boolean
  dirty: boolean
  boundSource: string | null
  catalog?: ModelCatalog
  issues: readonly WorkflowIssue[]
  checked?: WorkflowChecked
  actionError?: string
  onChange: (next: EditorDraft) => void
  onValidate: () => Promise<void>
  onSave: () => Promise<void>
  onDiscard: () => void
}

function WorkflowEditorForm({
  creating, draft, readOnly, busy, dirty, boundSource, catalog, issues, checked, actionError, onChange, onValidate, onSave, onDiscard,
}: EditorFormProps) {
  const { t } = usePanel()
  const baseId = useId()
  const formRef = useRef<HTMLFormElement>(null)

  useEffect(() => {
    const first = issues[0]
    if (!first || !formRef.current) return
    const targetPath = focusPathFor(first.path)
    const element = formRef.current.querySelector<HTMLElement>(`[data-wf-path="${targetPath}"]`)
    element?.focus()
  }, [issues])

  const idIssues = issuesFor(issues, path => path === 'id')
  const yamlIssues = issuesFor(issues, path => path === 'yaml' || path.startsWith('yaml.'))
  const capIssues = issuesFor(issues, path => path === 'cap')
  const otherIssues = issuesFor(issues, path => path !== 'id' && path !== 'yaml' && !path.startsWith('yaml.')
    && path !== 'cap' && path !== 'candidates' && !path.startsWith('candidates.'))

  const submit = (event: FormEvent) => {
    event.preventDefault()
    if (!readOnly && !busy) void onSave()
  }

  return <form ref={formRef} className="dt-form" onSubmit={submit}>
    {creating && <div className="dt-field">
      <span className="dt-field-head"><label htmlFor={`${baseId}-id`}>{t('workflow.id')}</label></span>
      <Input id={`${baseId}-id`} className="dt-mono" spellCheck={false} disabled={busy}
        data-wf-path="id" placeholder={t('workflow.idPlaceholder')} value={draft.id}
        onChange={event => onChange({ ...draft, id: event.target.value })} />
      <IssueList issues={idIssues} />
    </div>}

    <div className="dt-field">
      <span className="dt-field-head"><label htmlFor={`${baseId}-yaml`}>{t('workflow.yaml')}</label></span>
      <textarea id={`${baseId}-yaml`} className="dt-textarea dt-mono dt-wf-yaml" rows={14} spellCheck={false}
        data-wf-path="yaml" readOnly={readOnly} disabled={busy} value={draft.yaml}
        onChange={event => { if (!readOnly) onChange({ ...draft, yaml: event.target.value }) }} />
      <IssueList issues={yamlIssues} />
    </div>

    <div className="dt-field" data-wf-path="cap" tabIndex={-1}>
      <span className="dt-field-head">{t('workflow.cap')}</span>
      <SegmentedControl className="dt-field-segmented" label={t('workflow.cap')} value={draft.cap} disabled={readOnly || busy}
        options={[
          { value: 'read-only' as const, label: capLabel(t, 'read-only') },
          { value: 'accept-edits' as const, label: capLabel(t, 'accept-edits') },
        ]}
        onChange={cap => onChange({ ...draft, cap })} />
      <IssueList issues={capIssues} />
    </div>

    <CandidateEditor candidates={draft.candidates} catalog={catalog} readOnly={readOnly || busy} issues={issues}
      onChange={candidates => onChange({ ...draft, candidates })} />

    <IssueList issues={otherIssues} />
    {actionError && <p className="dt-error" role="alert">{actionError}</p>}

    {checked && <div className="dt-card dt-wf-checked" role="status">
      <div className="dt-row-title"><Dot state="done" /><span>{t('workflow.checkedTitle')}</span></div>
      <div className="dt-hint">{t('workflow.checkedMeta', { name: checked.name, steps: checked.steps })}</div>
      {checked.description && <div className="dt-hint">{checked.description}</div>}
      <KeyValues rows={[
        [t('workflow.hash'), <span className="dt-mono dt-wf-hash">{checked.sha256}</span>],
        [t('workflow.specHash'), <span className="dt-mono dt-wf-hash">{checked.specSha256}</span>],
      ]} />
    </div>}

    {!readOnly && boundSource && dirty && <p className="dt-banner" role="status">
      {t('workflow.sourceSaveWarning', { source: boundSource })}
    </p>}

    {!readOnly && <div className="dt-actions">
      <Button variant="outline" size="sm" disabled={busy} onClick={() => { void onValidate() }}>{t('workflow.validate')}</Button>
      <Button variant="primary" size="sm" type="submit" disabled={busy || (!creating && !dirty)}>
        {creating ? t('workflow.createAction') : t('workflow.saveAction')}
      </Button>
      {dirty && <Button variant="ghost" size="sm" disabled={busy} onClick={onDiscard}>{t('workflow.discardAction')}</Button>}
    </div>}
  </form>
}

interface DetailPaneProps {
  workflowKey: string
  items: readonly WorkflowSummary[]
  sources?: readonly SourceStatusRow[]
  catalog?: ModelCatalog
  onDirtyChange: (dirty: boolean) => void
  onDraftChange: () => void
  onSelectWorkflow: (key: string) => void
  onBack: () => void
  onDeleted: () => void
  reloadList: () => Promise<void>
}

function WorkflowDetailPane({
  workflowKey, items, sources, catalog, onDirtyChange, onDraftChange, onSelectWorkflow, onBack, onDeleted, reloadList,
}: DetailPaneProps) {
  const { t, call, notify } = usePanel()
  const { restarts } = usePanelData()
  const [selectedVersion, setSelectedVersion] = useState<number | undefined>(undefined)
  const [applied, setApplied] = useState<WorkflowDetail>()
  const [initialStored] = useState(() => readStoredDetailDraft(workflowKey))
  const [baseline, setBaseline] = useState<Baseline | undefined>(() => initialStored
    ? { revision: initialStored.baseRevision, version: initialStored.baseVersion, draft: initialStored.baseDraft }
    : undefined)
  const [draft, setDraft] = useState<EditorDraft | undefined>(() => initialStored?.draft)
  const [restored, setRestored] = useState(() => !!initialStored)
  const [issues, setIssues] = useState<WorkflowIssue[]>([])
  const [checked, setChecked] = useState<WorkflowChecked>()
  const [actionError, setActionError] = useState<string>()
  const [conflict, setConflict] = useState<{ message: string; latest: WorkflowDetail }>()
  const [sourceChoice, setSourceChoice] = useState('')
  const [approvalModal, setApprovalModal] = useState<FrozenApproval>()
  const [revokeModal, setRevokeModal] = useState<FrozenRevoke>()
  const [unbindModal, setUnbindModal] = useState<FrozenUnbind>()
  const [deleteModal, setDeleteModal] = useState<FrozenDelete>()
  const [pendingVersion, setPendingVersion] = useState<{ target: number | undefined }>()
  const busyRef = useRef(false)
  const [busy, setBusy] = useState(false)
  const validateSeq = useRef(0)

  const { data: polled, error: pollError, reload: reloadDetail } = usePoll(
    () => call('GET workflows/:key', selectedVersion === undefined
      ? { key: workflowKey }
      : { key: workflowKey, query: { version: selectedVersion } }),
    [call, workflowKey, selectedVersion, restarts],
  )

  const matchesView = (value: WorkflowDetail | undefined): value is WorkflowDetail =>
    !!value && value.workflow.key === workflowKey
    && (selectedVersion === undefined
      ? value.selected.version === value.workflow.version
      : value.selected.version === selectedVersion)

  const validPolled = matchesView(polled) ? polled : undefined
  const validApplied = matchesView(applied) ? applied : undefined
  const detail = validApplied && (!validPolled || validApplied.workflow.revision >= validPolled.workflow.revision)
    ? validApplied
    : validPolled

  const isHead = !!detail && detail.selected.version === detail.workflow.version
  const dirty = !!(isHead && baseline && draft && !sameDraft(draft, baseline.draft))

  useEffect(() => { onDirtyChange(dirty) }, [dirty, onDirtyChange])
  useEffect(() => () => { onDirtyChange(false) }, [onDirtyChange])

  // Persist unsaved head edits in sessionStorage so tab switches, external navigation, and refreshes do not silently drop YAML drafts.
  useEffect(() => {
    if (!isHead || !baseline || !draft) return
    const changed = sameDraft(draft, baseline.draft)
      ? writeStoredDetailDraft(workflowKey, undefined)
      : writeStoredDetailDraft(workflowKey, {
        baseRevision: baseline.revision, baseVersion: baseline.version, baseDraft: baseline.draft, draft,
      })
    if (changed) onDraftChange()
  }, [workflowKey, isHead, baseline, draft, onDraftChange])

  // Sync baseline & draft when detail loads or updates while clean; never silently rebase dirty edits onto a newer remote revision.
  useEffect(() => {
    if (!detail) return
    const incoming = fromDetailDraft(detail.workflow.id, detail.draft)
    if (!isHead) {
      if (!baseline || baseline.revision !== detail.workflow.revision || baseline.version !== detail.selected.version
        || !sameDraft(baseline.draft, incoming)) {
        setBaseline({ revision: detail.workflow.revision, version: detail.selected.version, draft: incoming })
        setDraft(incoming)
        setIssues([])
        setChecked(undefined)
        setConflict(undefined)
      }
      return
    }
    if (!baseline || !draft || !dirty) {
      if (!baseline || baseline.revision !== detail.workflow.revision || baseline.version !== detail.selected.version
        || !sameDraft(baseline.draft, incoming)) {
        setBaseline({ revision: detail.workflow.revision, version: detail.selected.version, draft: incoming })
        setDraft(incoming)
        setRestored(false)
      }
      return
    }
    if (sameDraft(draft, incoming)) {
      setBaseline({ revision: detail.workflow.revision, version: detail.selected.version, draft: incoming })
      setDraft(incoming)
      setRestored(false)
      setConflict(undefined)
      if (writeStoredDetailDraft(workflowKey, undefined)) onDraftChange()
      return
    }
    if (baseline.revision !== detail.workflow.revision && conflict?.latest.workflow.revision !== detail.workflow.revision) {
      setConflict({ message: t('workflow.conflict'), latest: detail })
    }
  }, [detail, isHead, baseline, draft, dirty, conflict?.latest.workflow.revision, t, workflowKey])

  useEffect(() => {
    if (detail && isHead) setSourceChoice(detail.workflow.source ?? '')
  }, [detail?.workflow.key, detail?.workflow.source, detail?.workflow.revision, isHead])

  const editDraft = (next: EditorDraft) => {
    validateSeq.current++
    setDraft(next)
    setRestored(false)
    setChecked(undefined)
    setActionError(undefined)
  }

  const applyServerDetail = (next: WorkflowDetail, syncDraft = true) => {
    setApplied(next)
    setConflict(undefined)
    setActionError(undefined)
    setIssues([])
    if (syncDraft) {
      const converted = fromDetailDraft(next.workflow.id, next.draft)
      setBaseline({ revision: next.workflow.revision, version: next.selected.version, draft: converted })
      setDraft(converted)
      setRestored(false)
      setChecked(undefined)
      if (writeStoredDetailDraft(workflowKey, undefined)) onDraftChange()
    }
  }

  const handleConflict = async (failure: ApiError) => {
    const message = workflowErrorText(t, failure)
    if (failure.details.code && failure.details.code !== 'revisionConflict'
      && failure.details.code !== 'hashMismatch' && failure.details.code !== 'approvalConflict') {
      setActionError(message)
      await Promise.all([reloadDetail(), reloadList()])
      return
    }
    try {
      const latest = await call('GET workflows/:key', { key: workflowKey })
      setApplied(latest)
      setConflict({ message, latest })
    } catch {
      setActionError(message)
    }
    await reloadList()
  }

  const runAction = async (fn: () => Promise<void>) => {
    if (busyRef.current) return
    busyRef.current = true
    setBusy(true)
    try { await fn() }
    finally { busyRef.current = false; setBusy(false) }
  }

  const handleValidate = async () => {
    if (!draft) return
    const seq = ++validateSeq.current
    const payload = toWorkflowDraft(draft)
    await runAction(async () => {
      setActionError(undefined)
      try {
        const result = await call('POST workflows/validate', { body: payload })
        if (seq !== validateSeq.current) return
        setIssues([])
        setChecked(result)
      } catch (failure) {
        if (seq !== validateSeq.current) return
        setChecked(undefined)
        if (failure instanceof ApiError && failure.status === 400) {
          setIssues(failure.issues)
          setActionError(failure.issues.length ? undefined : workflowErrorText(t, failure))
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const handleSave = async () => {
    if (!draft || !baseline || !detail) return
    const payload = { ...toWorkflowDraft(draft), revision: baseline.revision }
    await runAction(async () => {
      setActionError(undefined)
      try {
        const saved = await call('PUT workflows/:key', { key: workflowKey, body: payload })
        setSelectedVersion(undefined)
        applyServerDetail(saved, true)
        notify(t('saved'))
        await Promise.all([reloadDetail(), reloadList()])
      } catch (failure) {
        if (failure instanceof ApiError && failure.status === 400) {
          setIssues(failure.issues)
          setActionError(failure.issues.length ? undefined : workflowErrorText(t, failure))
        } else if (failure instanceof ApiError && failure.status === 409) {
          await handleConflict(failure)
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const confirmApprove = async (frozen: FrozenApproval) => {
    await runAction(async () => {
      setActionError(undefined)
      try {
        const updated = await call('POST workflows/:key/approve', {
          key: frozen.key,
          body: { revision: frozen.revision, version: frozen.version, sha256: frozen.sha256, specSha256: frozen.specSha256 },
        })
        setApprovalModal(undefined)
        applyServerDetail(updated, !dirty)
        notify(t('workflow.approvedDone', { version: frozen.version }))
        await Promise.all([reloadDetail(), reloadList()])
      } catch (failure) {
        setApprovalModal(undefined)
        if (failure instanceof ApiError && failure.status === 409) {
          await handleConflict(failure)
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const confirmRevoke = async (frozen: FrozenRevoke) => {
    await runAction(async () => {
      setActionError(undefined)
      try {
        const updated = await call('POST workflows/:key/revoke', {
          key: frozen.key,
          body: { revision: frozen.revision, version: frozen.version },
        })
        setRevokeModal(undefined)
        applyServerDetail(updated, !dirty)
        notify(t('workflow.revokedDone', { version: frozen.version }))
        await Promise.all([reloadDetail(), reloadList()])
      } catch (failure) {
        setRevokeModal(undefined)
        if (failure instanceof ApiError && failure.status === 409) {
          await handleConflict(failure)
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const handleBind = async () => {
    if (!detail || !sourceChoice) return
    const targetSource = sourceChoice
    const revision = detail.workflow.revision
    await runAction(async () => {
      setActionError(undefined)
      try {
        const updated = await call('PUT workflows/:key/source', {
          key: workflowKey,
          body: { revision, source: targetSource },
        })
        applyServerDetail(updated, !dirty)
        notify(t('workflow.boundDone', { source: sourceTitle(t, sources, targetSource) }))
        await Promise.all([reloadDetail(), reloadList()])
      } catch (failure) {
        if (failure instanceof ApiError && failure.status === 409) {
          await handleConflict(failure)
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const confirmUnbind = async (frozen: FrozenUnbind) => {
    await runAction(async () => {
      setActionError(undefined)
      try {
        const updated = await call('PUT workflows/:key/source', {
          key: frozen.key,
          body: { revision: frozen.revision, source: null },
        })
        setUnbindModal(undefined)
        applyServerDetail(updated, !dirty)
        notify(t('workflow.unboundDone'))
        await Promise.all([reloadDetail(), reloadList()])
      } catch (failure) {
        setUnbindModal(undefined)
        if (failure instanceof ApiError && failure.status === 409) {
          await handleConflict(failure)
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const confirmDelete = async (frozen: FrozenDelete) => {
    await runAction(async () => {
      setActionError(undefined)
      try {
        await call('DELETE workflows/:key', { key: frozen.key, body: { revision: frozen.revision } })
        setDeleteModal(undefined)
        writeStoredDetailDraft(frozen.key, undefined)
        notify(t('workflow.deletedDone', { id: frozen.id }))
        await reloadList()
        onDeleted()
      } catch (failure) {
        setDeleteModal(undefined)
        if (failure instanceof ApiError && failure.status === 409) {
          await handleConflict(failure)
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const switchVersion = (nextVersion: number | undefined) => {
    if (nextVersion === selectedVersion) return
    if (dirty) { setPendingVersion({ target: nextVersion }); return }
    setSelectedVersion(nextVersion)
  }

  const modals = <>
    <Modal open={!!approvalModal} onClose={() => setApprovalModal(undefined)} title={t('workflow.approveTitle')} closeLabel={t('close')}
      description={approvalModal ? t('workflow.approveDesc', { id: approvalModal.id, version: approvalModal.version }) : undefined}
      footer={<>
        <Button variant="ghost" onClick={() => setApprovalModal(undefined)}>{t('cancel')}</Button>
        <Button variant="primary" disabled={busy}
          onClick={() => { if (approvalModal) void confirmApprove(approvalModal) }}>{t('confirm')}</Button>
      </>}>
      {approvalModal && <KeyValues rows={[
        [t('workflow.cap'), capLabel(t, approvalModal.cap)],
        [t('workflow.candidates'), <ul className="dt-plain-list">{approvalModal.candidates.map((item, idx) => <li key={idx}
          className="dt-mono">{formatCandidate(item)}</li>)}</ul>],
        [t('workflow.hash'), <span className="dt-mono dt-wf-hash">{approvalModal.sha256}</span>],
        [t('workflow.specHash'), <span className="dt-mono dt-wf-hash">{approvalModal.specSha256}</span>],
      ]} />}
    </Modal>

    <Modal open={!!revokeModal} onClose={() => setRevokeModal(undefined)} title={t('workflow.revokeTitle')} closeLabel={t('close')}
      description={revokeModal ? t('workflow.revokeDesc', { id: revokeModal.id, version: revokeModal.version }) : undefined}
      footer={<>
        <Button variant="ghost" onClick={() => setRevokeModal(undefined)}>{t('cancel')}</Button>
        <Button variant="primary" disabled={busy}
          onClick={() => { if (revokeModal) void confirmRevoke(revokeModal) }}>{t('confirm')}</Button>
      </>} />

    <Modal open={!!unbindModal} onClose={() => setUnbindModal(undefined)} title={t('workflow.unbindTitle')} closeLabel={t('close')}
      description={unbindModal ? t('workflow.unbindDesc', { source: sourceTitle(t, sources, unbindModal.source) }) : undefined}
      footer={<>
        <Button variant="ghost" onClick={() => setUnbindModal(undefined)}>{t('cancel')}</Button>
        <Button variant="primary" disabled={busy}
          onClick={() => { if (unbindModal) void confirmUnbind(unbindModal) }}>{t('confirm')}</Button>
      </>} />

    <Modal open={!!deleteModal} onClose={() => setDeleteModal(undefined)} title={t('workflow.deleteTitle')} closeLabel={t('close')}
      description={deleteModal ? t('workflow.deleteDesc', { id: deleteModal.id }) : undefined}
      footer={<>
        <Button variant="ghost" onClick={() => setDeleteModal(undefined)}>{t('cancel')}</Button>
        <Button variant="primary" disabled={busy}
          onClick={() => { if (deleteModal) void confirmDelete(deleteModal) }}>{t('confirm')}</Button>
      </>} />

    <Modal open={!!pendingVersion} onClose={() => setPendingVersion(undefined)} title={t('workflow.discardTitle')} closeLabel={t('close')}
      description={t('workflow.discardMessage')}
      footer={<>
        <Button variant="ghost" onClick={() => setPendingVersion(undefined)}>{t('cancel')}</Button>
        <Button variant="primary" onClick={() => {
          const target = pendingVersion?.target
          setPendingVersion(undefined)
          writeStoredDetailDraft(workflowKey, undefined)
          setRestored(false)
          if (baseline) setDraft(baseline.draft)
          setSelectedVersion(target)
        }}>{t('confirm')}</Button>
      </>} />
  </>

  if (!detail) {
    if (pollError instanceof ApiError && pollError.missing) {
      return <div className="dt-wf-detail">
        <div className="dt-actions">
          <Button variant="ghost" size="sm" icon={<Icon name="chevron-left" />} onClick={onBack}>{t('workflow.backToList')}</Button>
        </div>
        <p className="dt-error" role="alert">{t('workflow.notFound')}</p>
        <div className="dt-actions">
          <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
            onClick={() => { void reloadList().then(onBack) }}>{t('workflow.reload')}</Button>
        </div>
      </div>
    }
    if (pollError instanceof ApiError && pollError.status === 409 && pollError.details.code === 'corruptSnapshot') {
      const summary = items.find(item => item.key === workflowKey)
      const summaryCanRevoke = !!summary && (summary.status === 'approved' || (summary.approvedAt !== null && summary.revokedAt === null))
      return <div className="dt-wf-detail">
        <div className="dt-wf-detail-head">
          <div className="dt-actions">
            <Button variant="ghost" size="sm" icon={<Icon name="chevron-left" />} onClick={onBack}>{t('workflow.backToList')}</Button>
          </div>
          {summary && <>
            <div className="dt-row-title">
              <Dot state={statusMeta(summary.status).dot} label={statusLabel(t, summary.status)} />
              <h2 className="dt-wf-name">{summary.name || summary.id}</h2>
              <Tag tone={statusMeta(summary.status).tone}>{statusLabel(t, summary.status)}</Tag>
            </div>
            <div className="dt-row-meta">
              <span className="dt-mono">{summary.id}</span>
              <span>{t('workflow.versionTag', { version: summary.version })}</span>
              <span>{t('workflow.revisionTag', { revision: summary.revision })}</span>
              <span>{t('workflow.source')}{t('labelSeparator')}{summary.source ? sourceTitle(t, sources, summary.source) : t('workflow.sourceUnbound')}</span>
            </div>
          </>}
        </div>
        <p className="dt-error" role="alert">{workflowErrorText(t, pollError)}</p>
        {pollError.issues.length > 0 && <IssueList issues={pollError.issues} />}
        {actionError && actionError !== workflowErrorText(t, pollError) && <p className="dt-error" role="alert">{actionError}</p>}
        <div className="dt-actions">
          <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
            onClick={() => { void Promise.all([reloadDetail(), reloadList()]) }}>{t('workflow.reload')}</Button>
          {summary && summaryCanRevoke && <Button variant="outline" size="sm" disabled={busy}
            onClick={() => setRevokeModal({
              key: summary.key, id: summary.id, revision: summary.revision, version: summary.version,
            })}>{t('workflow.revoke')}</Button>}
          {summary && summary.source && <Button variant="outline" size="sm" disabled={busy}
            onClick={() => setUnbindModal({
              key: summary.key, id: summary.id, revision: summary.revision, source: summary.source!,
            })}>{t('workflow.unbind')}</Button>}
          {summary && <Button variant="outline" size="sm" disabled={busy}
            onClick={() => setDeleteModal({
              key: summary.key, id: summary.id, revision: summary.revision,
            })}>{t('remove')}</Button>}
        </div>
        {modals}
      </div>
    }
    if (pollError) {
      return <div className="dt-wf-detail">
        <div className="dt-actions">
          <Button variant="ghost" size="sm" icon={<Icon name="chevron-left" />} onClick={onBack}>{t('workflow.backToList')}</Button>
        </div>
        <p className="dt-error" role="alert">{workflowErrorText(t, pollError)}</p>
        <div className="dt-actions">
          <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
            onClick={() => { void reloadDetail() }}>{t('workflow.reload')}</Button>
        </div>
      </div>
    }
    return <div className="dt-wf-detail"><LoadState loading /></div>
  }

  const { workflow, selected } = detail
  const style = statusMeta(selected.status)
  const canApprove = selected.status === 'pending' || selected.status === 'revoked'
  const canRevoke = selected.status === 'approved' || (selected.approvedAt !== null && selected.revokedAt === null)
  const headApproved = workflow.status === 'approved'
  const activeDraft = draft ?? fromDetailDraft(workflow.id, detail.draft)
  const takenBy = sourceChoice ? items.find(item => item.source === sourceChoice && item.key !== workflow.key) : undefined
  const knownSourceIds = new Set((sources ?? []).map(item => item.id))
  const legacySource = workflow.source && !knownSourceIds.has(workflow.source) ? workflow.source : undefined

  return <div className="dt-wf-detail">
    <div className="dt-wf-detail-head">
      <div className="dt-actions">
        <Button variant="ghost" size="sm" className="dt-wf-back" icon={<Icon name="chevron-left" />}
          onClick={onBack}>{t('workflow.backToList')}</Button>
      </div>
      <div className="dt-row-title">
        <Dot state={style.dot} label={statusLabel(t, selected.status)} />
        <h2 className="dt-wf-name">{selected.name || workflow.name || workflow.id}</h2>
        <Tag tone={style.tone}>{statusLabel(t, selected.status)}</Tag>
      </div>
      <div className="dt-row-meta">
        <span className="dt-mono">{workflow.id}</span>
        <span>{t('workflow.versionTag', { version: selected.version })}</span>
        <span>{t('workflow.revisionTag', { revision: workflow.revision })}</span>
        <span>{t('workflow.source')}{t('labelSeparator')}{workflow.source ? sourceTitle(t, sources, workflow.source) : t('workflow.sourceUnbound')}</span>
        {selected.approvedAt && <span>{t('workflow.approvedAt', { time: '' })}<When at={selected.approvedAt} /></span>}
        {selected.revokedAt && <span>{t('workflow.revokedAt', { time: '' })}<When at={selected.revokedAt} /></span>}
      </div>
    </div>

    {pollError && <div className="dt-banner dt-danger" role="alert">
      <span>{workflowErrorText(t, pollError)}</span>
      <div className="dt-banner-actions">
        <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
          onClick={() => { void reloadDetail() }}>{t('workflow.reload')}</Button>
      </div>
    </div>}

    {workflow.origin === 'catalog' && <Hint>{t('workflow.catalogOrigin')}</Hint>}
    {workflow.source && workflow.status !== 'approved' && <p className="dt-banner" role="status">
      {t('workflow.sourceCannotAccept')}
    </p>}
    {!isHead && <p className="dt-banner" role="status">{t('workflow.historyReadOnly')}</p>}
    {selected.status === 'drifted' && <p className="dt-banner dt-danger" role="alert">{t('workflow.driftedHint')}</p>}
    {detail.issues.length > 0 && <IssueList issues={detail.issues} />}

    <KeyValues rows={[
      [t('workflow.hash'), <span className="dt-mono dt-wf-hash">{selected.sha256}</span>],
      [t('workflow.specHash'), <span className="dt-mono dt-wf-hash">{selected.specSha256}</span>],
    ]} />

    <div className="dt-wf-bar">
      <div className="dt-field dt-wf-version-pick">
        <span className="dt-field-head"><label htmlFor={`wf-ver-${workflow.key}`}>{t('workflow.version')}</label></span>
        <select id={`wf-ver-${workflow.key}`} className="dt-select" value={String(selected.version)}
          onChange={event => {
            const picked = Number(event.target.value)
            switchVersion(picked === workflow.version ? undefined : picked)
          }}>
          {detail.versions.map(ver => <option key={ver.version} value={String(ver.version)}>
            {`${t('workflow.versionTag', { version: ver.version })}${ver.version === workflow.version ? ` (${t('workflow.versionCurrent')})` : ''} · ${statusLabel(t, ver.status)}`}
          </option>)}
        </select>
      </div>
      <div className="dt-actions">
        {canApprove && <Button variant="primary" size="sm" disabled={busy || dirty}
          onClick={() => setApprovalModal({
            key: workflow.key, id: workflow.id, revision: workflow.revision, version: selected.version,
            sha256: selected.sha256, specSha256: selected.specSha256, cap: detail.draft.cap, candidates: detail.draft.candidates,
          })}>{t('workflow.approve')}</Button>}
        {canRevoke && <Button variant="outline" size="sm" disabled={busy || dirty}
          onClick={() => setRevokeModal({
            key: workflow.key, id: workflow.id, revision: workflow.revision, version: selected.version,
          })}>{t('workflow.revoke')}</Button>}
      </div>
    </div>
    {dirty && <Hint>{t(restored ? 'workflow.draftRestored' : 'workflow.unsavedHint')}</Hint>}

    {conflict && <div className="dt-card dt-wf-conflict" role="alert">
      <div className="dt-error">{conflict.message}</div>
      <div className="dt-hint">{t('workflow.conflictLatest', { version: conflict.latest.workflow.version,
        revision: conflict.latest.workflow.revision })}</div>
      <pre className="dt-pre">{conflict.latest.draft.yaml}</pre>
      <div className="dt-actions">
        <Button variant="outline" size="sm" onClick={() => {
          applyServerDetail(conflict.latest, true)
        }}>{t('workflow.loadLatest')}</Button>
        <Button variant="primary" size="sm" onClick={() => {
          const latestDraft = fromDetailDraft(conflict.latest.workflow.id, conflict.latest.draft)
          setBaseline({ revision: conflict.latest.workflow.revision, version: conflict.latest.workflow.version, draft: latestDraft })
          setConflict(undefined)
        }}>{t('workflow.continueEditing')}</Button>
      </div>
    </div>}

    <WorkflowEditorForm
      creating={false}
      draft={activeDraft}
      readOnly={!isHead}
      busy={busy}
      dirty={dirty}
      boundSource={workflow.source}
      catalog={catalog}
      issues={issues}
      checked={checked}
      actionError={actionError}
      onChange={editDraft}
      onValidate={handleValidate}
      onSave={handleSave}
      onDiscard={() => {
        if (!baseline) return
        validateSeq.current++
        writeStoredDetailDraft(workflowKey, undefined)
        const latestDraft = detail ? fromDetailDraft(detail.workflow.id, detail.draft) : baseline.draft
        if (detail) setBaseline({ revision: detail.workflow.revision, version: detail.selected.version, draft: latestDraft })
        setDraft(latestDraft)
        setRestored(false)
        setIssues([])
        setChecked(undefined)
        setActionError(undefined)
        setConflict(undefined)
      }}
    />

    {isHead && <Section title={t('workflow.source')} icon="settings">
      {!headApproved && <Hint>{t('workflow.sourceRequiresApproved')}</Hint>}
      <div className="dt-wf-source-row">
        <select className="dt-select" aria-label={t('workflow.source')} value={sourceChoice} disabled={busy || dirty}
          onChange={event => setSourceChoice(event.target.value)}>
          <option value="">{t('workflow.sourceChoose')}</option>
          {legacySource && <option value={legacySource}>{`${legacySource} (${t('workflow.sourceLegacy')})`}</option>}
          {(sources ?? []).map(src => {
            const owner = items.find(item => item.source === src.id && item.key !== workflow.key)
            const notes = [
              !src.installed ? t('workflow.sourceMissing') : '',
              !src.enabled ? t('workflow.sourceDisabled') : '',
              owner ? t('workflow.sourceTaken', { id: owner.id }) : '',
            ].filter(Boolean)
            const label = notes.length > 0 ? `${localized(t, src.title)} (${notes.join(', ')})` : localized(t, src.title)
            return <option key={src.id} value={src.id}>{label}</option>
          })}
        </select>
        <Button variant="primary" size="sm" disabled={busy || dirty || !headApproved || !sourceChoice || sourceChoice === workflow.source}
          onClick={() => { void handleBind() }}>{t('workflow.bind')}</Button>
        {workflow.source && <Button variant="outline" size="sm" disabled={busy || dirty}
          onClick={() => setUnbindModal({
            key: workflow.key, id: workflow.id, revision: workflow.revision, source: workflow.source!,
          })}>{t('workflow.unbind')}</Button>}
      </div>
      {takenBy && <div className="dt-row-meta">
        <span>{t('workflow.sourceTakenHint', { source: sourceTitle(t, sources, sourceChoice), id: takenBy.id })}</span>
        <button type="button" className="dt-textlink" onClick={() => onSelectWorkflow(takenBy.key)}>
          {t('workflow.sourceOpenOwner')}
        </button>
      </div>}
    </Section>}

    <div className="dt-danger-zone">
      <span className="dt-hint">{t('workflow.deleteHint')}</span>
      <Button variant="outline" size="sm" disabled={busy}
        onClick={() => setDeleteModal({ key: workflow.key, id: workflow.id, revision: workflow.revision })}>{t('remove')}</Button>
    </div>

    {modals}
  </div>
}

interface CreatePaneProps {
  catalog?: ModelCatalog
  onDirtyChange: (dirty: boolean) => void
  onCreated: (detail: WorkflowDetail) => void
  onCancel: () => void
  reloadList: () => Promise<void>
}

function WorkflowCreatePane({ catalog, onDirtyChange, onCreated, onCancel, reloadList }: CreatePaneProps) {
  const { t, call, notify } = usePanel()
  const [initialStored] = useState(() => readStoredCreateDraft())
  const [draft, setDraft] = useState<EditorDraft>(() => initialStored ?? BLANK_DRAFT())
  const [restored, setRestored] = useState(() => !!initialStored)
  const [issues, setIssues] = useState<WorkflowIssue[]>([])
  const [checked, setChecked] = useState<WorkflowChecked>()
  const [actionError, setActionError] = useState<string>()
  const busyRef = useRef(false)
  const [busy, setBusy] = useState(false)
  const validateSeq = useRef(0)

  const dirty = !sameDraft(draft, BLANK_DRAFT())
  useEffect(() => { onDirtyChange(dirty) }, [dirty, onDirtyChange])
  useEffect(() => () => { onDirtyChange(false) }, [onDirtyChange])
  useEffect(() => { writeStoredCreateDraft(dirty ? draft : undefined) }, [dirty, draft])

  const editDraft = (next: EditorDraft) => {
    validateSeq.current++
    setDraft(next)
    setRestored(false)
    setChecked(undefined)
    setActionError(undefined)
  }

  const runAction = async (fn: () => Promise<void>) => {
    if (busyRef.current) return
    busyRef.current = true
    setBusy(true)
    try { await fn() }
    finally { busyRef.current = false; setBusy(false) }
  }

  const handleValidate = async () => {
    const seq = ++validateSeq.current
    const payload = toWorkflowDraft(draft)
    await runAction(async () => {
      setActionError(undefined)
      try {
        const result = await call('POST workflows/validate', { body: payload })
        if (seq !== validateSeq.current) return
        setIssues([])
        setChecked(result)
      } catch (failure) {
        if (seq !== validateSeq.current) return
        setChecked(undefined)
        if (failure instanceof ApiError && failure.status === 400) {
          setIssues(failure.issues)
          setActionError(failure.issues.length ? undefined : workflowErrorText(t, failure))
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  const handleSave = async () => {
    if (!draft.id.trim() || draft.id !== draft.id.trim()) {
      setIssues([{ path: 'id', message: t('workflow.idRequired') }])
      return
    }
    const payload = { id: draft.id, ...toWorkflowDraft(draft) }
    await runAction(async () => {
      setActionError(undefined)
      try {
        const created = await call('POST workflows', { body: payload })
        setIssues([])
        writeStoredCreateDraft(undefined)
        notify(t('saved'))
        await reloadList()
        onCreated(created)
      } catch (failure) {
        if (failure instanceof ApiError && failure.status === 400) {
          setIssues(failure.issues)
          setActionError(failure.issues.length ? undefined : workflowErrorText(t, failure))
        } else {
          setActionError(workflowErrorText(t, failure))
        }
      }
    })
  }

  return <div className="dt-wf-detail">
    <div className="dt-wf-detail-head">
      <div className="dt-actions">
        <Button variant="ghost" size="sm" className="dt-wf-back" icon={<Icon name="chevron-left" />}
          onClick={onCancel}>{t('workflow.backToList')}</Button>
      </div>
      <div className="dt-row-title"><h2 className="dt-wf-name">{t('workflow.new')}</h2></div>
    </div>
    {dirty && <Hint>{t(restored ? 'workflow.draftRestored' : 'workflow.unsavedHint')}</Hint>}
    <WorkflowEditorForm
      creating
      draft={draft}
      readOnly={false}
      busy={busy}
      dirty={dirty}
      boundSource={null}
      catalog={catalog}
      issues={issues}
      checked={checked}
      actionError={actionError}
      onChange={editDraft}
      onValidate={handleValidate}
      onSave={handleSave}
      onDiscard={onCancel}
    />
  </div>
}

export function WorkflowsPage({ selectedKey }: { selectedKey?: string }) {
  const { t, call, navigate } = usePanel()
  const { restarts } = usePanelData()
  const { data: listData, error: listError, reload: reloadList } = usePoll(() => call('GET workflows'), [call, restarts])
  const { data: sources } = usePoll(() => call('GET sources'), [call, restarts])
  const [catalog, setCatalog] = useState<ModelCatalog>()
  const [creating, setCreating] = useState(false)
  const [lastSelected, setLastSelected] = useState<string | undefined>(selectedKey)
  const [dirty, setDirty] = useState(false)
  const [pendingMove, setPendingMove] = useState<() => void>()
  const [, setDraftTick] = useState(0)
  const syncDraftBadges = useRef(() => setDraftTick(tick => tick + 1)).current

  useEffect(() => { call('GET models').then(setCatalog, () => {}) }, [call, restarts])
  useEffect(() => { if (selectedKey) { setCreating(false); setLastSelected(selectedKey) } }, [selectedKey])
  useEffect(() => {
    if (!dirty) return
    const onBeforeUnload = (event: BeforeUnloadEvent) => {
      event.preventDefault()
      event.returnValue = ''
    }
    window.addEventListener('beforeunload', onBeforeUnload)
    return () => { window.removeEventListener('beforeunload', onBeforeUnload) }
  }, [dirty])

  const guardMove = (action: () => void) => {
    if (dirty) { setPendingMove(() => action); return }
    action()
  }

  const openWorkflow = (key: string) => guardMove(() => {
    setCreating(false)
    setLastSelected(key)
    navigate({ page: 'workflows', id: key })
  })

  const openCreate = () => guardMove(() => {
    setCreating(true)
    if (selectedKey) navigate({ page: 'workflows' }, true)
  })

  const backToList = () => guardMove(() => {
    setCreating(false)
    if (selectedKey) navigate({ page: 'workflows' })
  })

  const items = listData?.items ?? []
  const detailOpen = creating || !!selectedKey
  const highlightedKey = selectedKey ?? lastSelected
  const hasCreateDraft = readStoredCreateDraft() !== undefined

  return <div className="dt-wf-layout" data-view={detailOpen ? 'detail' : 'list'}>
    <div className="dt-wf-list-pane">
      <div className="dt-status-head">
        <h2 className="dt-status-title">{t('tab.workflows')}<span className="dt-count">{listData ? items.length : ''}</span></h2>
        <Button variant="primary" size="sm" icon={<Icon name="plus" size={14} />} onClick={openCreate}>{t('workflow.new')}</Button>
      </div>
      {!creating && !selectedKey && hasCreateDraft && <div className="dt-banner" role="status">
        <span>{t('workflow.createDraftBanner')}</span>
        <div className="dt-banner-actions">
          <Button variant="primary" size="sm" onClick={() => setCreating(true)}>{t('workflow.resumeDraft')}</Button>
          <Button variant="ghost" size="sm" onClick={() => {
            writeStoredCreateDraft(undefined)
            setDraftTick(tick => tick + 1)
          }}>{t('workflow.discardAction')}</Button>
        </div>
      </div>}
      {!listData && <LoadState error={listError} loading />}
      {listError && listData && <div className="dt-banner dt-danger" role="alert">
        <span>{workflowErrorText(t, listError)}</span>
        <div className="dt-banner-actions">
          <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
            onClick={() => { void reloadList() }}>{t('workflow.reload')}</Button>
        </div>
      </div>}
      {!listData && listError && <div className="dt-actions">
        <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
          onClick={() => { void reloadList() }}>{t('workflow.reload')}</Button>
      </div>}
      {listData && items.length === 0 && <div className="dt-card">
        <Hint>{t('workflow.empty')}</Hint>
        <div className="dt-actions">
          <Button variant="primary" size="sm" icon={<Icon name="plus" size={14} />} onClick={openCreate}>{t('workflow.new')}</Button>
        </div>
      </div>}
      {items.length > 0 && <ul className="dt-list">
        {items.map(item => {
          const style = statusMeta(item.status)
          const active = !creating && highlightedKey === item.key
          const blockedSource = !!item.source && item.status !== 'approved'
          const hasDraft = readStoredDetailDraft(item.key) !== undefined
          return <li key={item.key} className={`dt-row dt-link dt-wf-item${active ? ' dt-wf-item-active' : ''}`}>
            <Dot state={style.dot} label={statusLabel(t, item.status)} />
            <div className="dt-row-main">
              <div className="dt-row-title">
                <button type="button" className="dt-open" aria-current={active ? 'true' : undefined}
                  onClick={() => openWorkflow(item.key)}>{item.name || item.id}</button>
                <Tag tone={style.tone}>{statusLabel(t, item.status)}</Tag>
                {hasDraft && <Tag tone="warning">{t('workflow.unsavedTag')}</Tag>}
              </div>
              <div className="dt-row-meta">
                <span className="dt-mono">{item.id}</span>
                <span>{t('workflow.versionTag', { version: item.version })}</span>
                <span>{item.source ? sourceTitle(t, sources, item.source) : t('workflow.sourceUnbound')}</span>
                <span className="dt-mono">{item.sha256.slice(0, 12)}</span>
              </div>
              {blockedSource && <span className="dt-status-text" data-state="warning">{t('workflow.sourceCannotAccept')}</span>}
            </div>
          </li>
        })}
      </ul>}
    </div>

    <div className="dt-wf-detail-pane">
      {creating ? <WorkflowCreatePane
        catalog={catalog}
        onDirtyChange={setDirty}
        onCreated={created => {
          setCreating(false)
          setDirty(false)
          setLastSelected(created.workflow.key)
          navigate({ page: 'workflows', id: created.workflow.key })
        }}
        onCancel={backToList}
        reloadList={reloadList}
      /> : selectedKey ? <WorkflowDetailPane
        key={selectedKey}
        workflowKey={selectedKey}
        items={items}
        sources={sources}
        catalog={catalog}
        onDirtyChange={setDirty}
        onDraftChange={syncDraftBadges}
        onSelectWorkflow={openWorkflow}
        onBack={backToList}
        onDeleted={() => {
          setDirty(false)
          navigate({ page: 'workflows' })
        }}
        reloadList={reloadList}
      /> : <Hint>{t('workflow.selectHint')}</Hint>}
    </div>

    <Modal open={!!pendingMove} onClose={() => setPendingMove(undefined)} title={t('workflow.discardTitle')} closeLabel={t('close')}
      description={t('workflow.discardMessage')}
      footer={<>
        <Button variant="ghost" onClick={() => setPendingMove(undefined)}>{t('cancel')}</Button>
        <Button variant="primary" onClick={() => {
          const action = pendingMove
          setPendingMove(undefined)
          if (creating) writeStoredCreateDraft(undefined)
          else if (selectedKey) writeStoredDetailDraft(selectedKey, undefined)
          setDraftTick(tick => tick + 1)
          setDirty(false)
          action?.()
        }}>{t('confirm')}</Button>
      </>} />
  </div>
}
