/** Ticket detail workflow section: run status, parallel batch steps, safe outputs, and optimistic-locked human decisions. */
import { useId, useRef, useState, type FormEvent } from 'react'
import { ApiError, type HumanDecision, type WorkflowBatchTurn, type WorkflowView } from './api.ts'
import { Button, Dot, Icon, Tag, type DotState, type TagTone } from './controls.tsx'
import type { DshSuperagentKey } from './locales.ts'
import { usePanel, usePanelData } from './provider.tsx'
import { workflowErrorText, type T } from './text.ts'
import { Hint, MarkdownLite, Section, SessionButton } from './widgets.tsx'

type RunPhase = WorkflowView['phase']
type TurnPhase = WorkflowBatchTurn['phase']
type StepReport = NonNullable<WorkflowView['lastOutput']>

const LIVE_RUN_PHASES: ReadonlySet<RunPhase> = new Set(['queued', 'executing', 'submitted', 'input', 'review'])

/** Whether a workflow run is still live (non-terminal). */
export const isLiveRunPhase = (phase: RunPhase): boolean => LIVE_RUN_PHASES.has(phase)

/** Whether a single turn phase waits on an explicit human decision in the panel. */
export const isActionableTurnPhase = (phase: TurnPhase): boolean => phase === 'input' || phase === 'review'

/** Whether an open Ticket currently has at least one live workflow turn waiting for human input or review. */
export function hasActiveHumanTurn(ticketOpen: boolean, view: WorkflowView | undefined): boolean {
  return ticketOpen && !!view && isLiveRunPhase(view.phase) && view.batch.some(turn => isActionableTurnPhase(turn.phase))
}

function phaseTone(phase: RunPhase | TurnPhase): { tone: TagTone; dot: DotState } {
  switch (phase) {
    case 'done': case 'ready': return { tone: 'success', dot: 'done' }
    case 'executing': case 'starting': return { tone: 'info', dot: 'ongoing' }
    case 'input': case 'review': case 'blocked': case 'limited': return { tone: 'warning', dot: 'warning' }
    case 'failed': case 'expired': return { tone: 'danger', dot: 'error' }
    default: return { tone: 'neutral', dot: 'idle' }
  }
}

const phaseLabel = (t: T, phase: RunPhase | TurnPhase): string => t(`workflow.phase.${phase}` as DshSuperagentKey)

function LongMarkdown({ text }: { text: string }) {
  const { t } = usePanel()
  const [open, setOpen] = useState(false)
  const long = text.length > 480 || text.split('\n').length > 8
  return <div className="dt-wf-text">
    <div className={long && !open ? 'dt-clamp-8' : undefined}><MarkdownLite text={text} /></div>
    {long && <button type="button" className="dt-textlink dt-more" aria-expanded={open}
      onClick={() => setOpen(!open)}>{open ? t('collapse') : t('expand')}</button>}
  </div>
}

function OutputBlock({ report, title }: { report: StepReport; title?: string }) {
  const { t } = usePanel()
  const hasAny = report.outcome !== undefined || !!report.note || !!report.document
  if (!hasAny) return null
  return <div className="dt-wf-output">
    {title && <div className="dt-wf-sublabel">{title}</div>}
    {report.outcome !== undefined && <div className="dt-row-meta">
      <span>{t('workflow.outcome')}{t('labelSeparator')}</span><Tag tone="neutral">{report.outcome}</Tag>
    </div>}
    {report.note && <LongMarkdown text={report.note} />}
    {report.document && <div className="dt-wf-doc">
      <div className="dt-wf-sublabel">{t('workflow.stepDocument')}</div>
      <LongMarkdown text={report.document} />
    </div>}
  </div>
}

type ActionPayload =
  | { action: 'input'; value: string; outcome?: string }
  | { action: 'approve' }
  | { action: 'send_back'; outcome: string; comment: string }

interface TurnFormProps {
  turn: WorkflowBatchTurn
  disabled: boolean
  conflictMessage?: string
  onSubmit: (turn: WorkflowBatchTurn, payload: ActionPayload, clear: () => void) => Promise<string | undefined>
}

function TurnActionForm({ turn, disabled, conflictMessage, onSubmit }: TurnFormProps) {
  const { t } = usePanel()
  const baseId = useId()
  const [value, setValue] = useState('')
  const [outcome, setOutcome] = useState('')
  const [backOutcome, setBackOutcome] = useState(turn.back[0] ?? '')
  const [comment, setComment] = useState('')
  const [error, setError] = useState<string>()

  const heading = `${turn.step} · ${t('workflow.round', { round: turn.round })}`
  const clearInput = () => { setValue(''); setOutcome(''); setError(undefined) }
  const clearReview = () => { setComment(''); setBackOutcome(turn.back[0] ?? ''); setError(undefined) }

  if (turn.phase === 'input') {
    const submitInput = async (event: FormEvent) => {
      event.preventDefault()
      if (disabled) return
      if (turn.required && !value.trim()) { setError(t('workflow.inputRequired')); return }
      if (turn.choices.length > 0 && value !== '' && !turn.choices.includes(value)) {
        setError(t('workflow.inputInvalidChoice'))
        return
      }
      if (turn.outcomes.length > 0 && !turn.outcomes.includes(outcome)) {
        setError(t('workflow.outcomeRequired'))
        return
      }
      setError(undefined)
      const payload: ActionPayload = turn.outcomes.length > 0
        ? { action: 'input', value: turn.required || value ? value : '', outcome }
        : { action: 'input', value: turn.required || value ? value : '' }
      const failure = await onSubmit(turn, payload, clearInput)
      if (failure) setError(failure)
    }

    const inputId = `${baseId}-input`
    const outcomeId = `${baseId}-outcome`
    return <form className="dt-wf-turn-form" aria-label={heading} onSubmit={event => { void submitInput(event) }}>
      {conflictMessage && <p className="dt-error" role="alert">{conflictMessage}</p>}
      {turn.choices.length > 0 ? <div className="dt-field">
        <span className="dt-field-head">{`${turn.step} · ${t('workflow.inputValue')}`}</span>
        <div className="dt-wf-radios" role="radiogroup" aria-label={`${turn.step} · ${t('workflow.inputValue')}`}>
          {!turn.required && <label className="dt-wf-radio">
            <input type="radio" name={`${baseId}-choice`} value="" checked={value === ''} disabled={disabled}
              onChange={() => { setValue(''); setError(undefined) }} />
            <span>{t('workflow.inputEmptyChoice')}</span>
          </label>}
          {turn.choices.map(choice => <label key={choice} className="dt-wf-radio">
            <input type="radio" name={`${baseId}-choice`} value={choice} checked={value === choice} disabled={disabled}
              onChange={() => { setValue(choice); setError(undefined) }} />
            <span>{choice}</span>
          </label>)}
        </div>
      </div> : <div className="dt-field">
        <span className="dt-field-head"><label htmlFor={inputId}>{`${turn.step} · ${t('workflow.inputValue')}`}</label></span>
        <textarea id={inputId} className="dt-textarea" rows={3} value={value} disabled={disabled}
          placeholder={t('workflow.inputPlaceholder')}
          onChange={event => { setValue(event.target.value); setError(undefined) }} />
      </div>}
      {turn.outcomes.length > 0 && <div className="dt-field">
        <span className="dt-field-head"><label htmlFor={outcomeId}>{`${turn.step} · ${t('workflow.outcome')}`}</label></span>
        <select id={outcomeId} className="dt-select" value={outcome} disabled={disabled}
          onChange={event => { setOutcome(event.target.value); setError(undefined) }}>
          <option value="">{t('workflow.outcomeChoose')}</option>
          {turn.outcomes.map(item => <option key={item} value={item}>{item}</option>)}
        </select>
      </div>}
      {error && <p className="dt-error" role="alert">{error}</p>}
      <div className="dt-actions">
        <Button variant="primary" size="sm" type="submit" disabled={disabled}>{t('workflow.input')}</Button>
      </div>
    </form>
  }

  // Review turn: approve (exact minimal payload) + optional send_back when `turn.back` is non-empty.
  const activeBack = turn.back.includes(backOutcome) ? backOutcome : (turn.back[0] ?? '')
  const approve = async () => {
    if (disabled) return
    setError(undefined)
    const failure = await onSubmit(turn, { action: 'approve' }, clearReview)
    if (failure) setError(failure)
  }
  const sendBack = async (event: FormEvent) => {
    event.preventDefault()
    if (disabled) return
    if (!turn.back.includes(activeBack)) { setError(t('workflow.outcomeRequired')); return }
    if (!comment.trim()) { setError(t('workflow.commentRequired')); return }
    setError(undefined)
    const failure = await onSubmit(turn, { action: 'send_back', outcome: activeBack, comment }, clearReview)
    if (failure) setError(failure)
  }

  const backOutcomeId = `${baseId}-back-outcome`
  const commentId = `${baseId}-comment`
  return <div className="dt-wf-turn-form" role="group" aria-label={heading}>
    {conflictMessage && <p className="dt-error" role="alert">{conflictMessage}</p>}
    <div className="dt-actions">
      <Button variant="primary" size="sm" disabled={disabled} onClick={() => { void approve() }}>{t('workflow.pass')}</Button>
    </div>
    {turn.back.length > 0 && <form className="dt-wf-sendback" onSubmit={event => { void sendBack(event) }}>
      <div className="dt-field">
        <span className="dt-field-head"><label htmlFor={backOutcomeId}>{`${turn.step} · ${t('workflow.outcome')}`}</label></span>
        <select id={backOutcomeId} className="dt-select" value={activeBack} disabled={disabled}
          onChange={event => { setBackOutcome(event.target.value); setError(undefined) }}>
          {turn.back.map(item => <option key={item} value={item}>{item}</option>)}
        </select>
      </div>
      <div className="dt-field">
        <span className="dt-field-head"><label htmlFor={commentId}>{`${turn.step} · ${t('workflow.comment')}`}</label></span>
        <textarea id={commentId} className="dt-textarea" rows={2} value={comment} disabled={disabled}
          placeholder={t('workflow.commentPlaceholder')}
          onChange={event => { setComment(event.target.value); setError(undefined) }} />
      </div>
      <div className="dt-actions">
        <Button variant="outline" size="sm" type="submit" disabled={disabled}>{t('workflow.sendBack')}</Button>
      </div>
    </form>}
    {error && <p className="dt-error" role="alert">{error}</p>}
  </div>
}

export interface TicketWorkflowProps {
  ticketId: string
  ticketOpen: boolean
  view: WorkflowView
  pollError?: Error
  reloadWorkflow: () => Promise<void>
  reloadTicket: () => Promise<void>
}

export function TicketWorkflowSection({ ticketId, ticketOpen, view, pollError, reloadWorkflow, reloadTicket }: TicketWorkflowProps) {
  const { t, call, notify } = usePanel()
  const { reload: reloadPanel } = usePanelData()
  const submittingRef = useRef(false)
  const [submitting, setSubmitting] = useState(false)
  const [conflict, setConflict] = useState<{ assignmentId: string; step: string; round: number; message: string }>()
  const [submitError, setSubmitError] = useState<string>()

  const runLive = ticketOpen && isLiveRunPhase(view.phase)
  const readyCount = view.batch.filter(turn => turn.phase === 'ready').length
  const runStyle = phaseTone(view.phase)
  const conflictTargetStillActive = !!conflict && conflict.assignmentId === view.assignment_id
    && runLive && view.batch.some(turn => turn.step === conflict.step && turn.round === conflict.round && isActionableTurnPhase(turn.phase))

  const handleSubmit = async (turn: WorkflowBatchTurn, payload: ActionPayload, clear: () => void): Promise<string | undefined> => {
    if (submittingRef.current || pollError) return undefined
    submittingRef.current = true
    setSubmitting(true)
    setSubmitError(undefined)
    const target = { assignment_id: view.assignment_id, step: turn.step, round: turn.round, revision: view.revision }
    const body: HumanDecision = payload.action === 'input'
      ? { ...target, action: 'input', value: payload.value, ...payload.outcome !== undefined ? { outcome: payload.outcome } : {} }
      : payload.action === 'approve'
        ? { ...target, action: 'approve' }
        : { ...target, action: 'send_back', outcome: payload.outcome, comment: payload.comment }
    try {
      await call('POST tickets/:id/workflow', { id: ticketId, body })
      clear()
      setConflict(prev => prev && prev.step === turn.step && prev.round === turn.round ? undefined : prev)
      notify(t('workflow.decisionAccepted'))
      await Promise.all([reloadWorkflow(), reloadTicket(), reloadPanel()])
      return undefined
    } catch (failure) {
      if (failure instanceof ApiError && failure.status === 400) {
        return workflowErrorText(t, failure)
      }
      if (failure instanceof ApiError && failure.status === 409) {
        const message = `${t('workflow.staleTurn')} ${workflowErrorText(t, failure)}`
        setConflict({ assignmentId: view.assignment_id, step: turn.step, round: turn.round, message })
        await reloadWorkflow()
        return undefined
      }
      const message = workflowErrorText(t, failure)
      setSubmitError(message)
      await reloadWorkflow()
      return undefined
    } finally {
      submittingRef.current = false
      setSubmitting(false)
    }
  }

  return <Section title={t('term.workflow')} icon="queue" badge={<>
    <span className="dt-mono">{view.workflow_id}</span>
    <Tag tone={runStyle.tone}>{phaseLabel(t, view.phase)}</Tag>
    {view.batch.length > 0 && <span className="dt-hint" role="status">{t('workflow.batch', { ready: readyCount,
      total: view.batch.length })}</span>}
  </>}>
    {view.error && <p className="dt-banner dt-danger" role="alert">{view.error}</p>}
    {pollError && <div className="dt-banner dt-danger" role="alert">
      <span>{t('workflow.pollPaused')} ({workflowErrorText(t, pollError)})</span>
      <div className="dt-banner-actions">
        <Button variant="outline" size="sm" icon={<Icon name="refresh" size={14} />}
          onClick={() => { void reloadWorkflow() }}>{t('workflow.reload')}</Button>
      </div>
    </div>}
    {submitError && <p className="dt-error" role="alert">{submitError}</p>}
    {conflict && !conflictTargetStillActive && <p className="dt-banner" role="alert">
      {`${conflict.step} · ${t('workflow.round', { round: conflict.round })}${t('labelSeparator')}${conflict.message}`}
    </p>}
    {view.batch.length > 0 && <ul className="dt-list">
      {view.batch.map(turn => {
        const style = phaseTone(turn.phase)
        const actionable = runLive && isActionableTurnPhase(turn.phase)
        const turnConflict = conflict && conflict.assignmentId === view.assignment_id
          && conflict.step === turn.step && conflict.round === turn.round ? conflict.message : undefined
        const sessionId = turn.session_id?.trim() ? turn.session_id : null
        return <li key={`${view.assignment_id}:${turn.step}:${turn.round}`} className="dt-row dt-wf-turn">
          <Dot state={style.dot} label={phaseLabel(t, turn.phase)} />
          <div className="dt-row-main">
            <div className="dt-row-title">
              <span className="dt-mono">{turn.step}</span>
              <span className="dt-hint">{t('workflow.round', { round: turn.round })}</span>
              <Tag tone={style.tone}>{phaseLabel(t, turn.phase)}</Tag>
            </div>
            {turn.phase === 'ready' && <Hint>{t('workflow.readyWaiting')}</Hint>}
            {turn.phase === 'submitted' && <Hint>{t('workflow.submittedSettling')}</Hint>}
            {turn.prompt && <div className="dt-wf-prompt">
              <div className="dt-wf-sublabel">{t('workflow.stepPrompt')}</div>
              <LongMarkdown text={turn.prompt} />
            </div>}
            {turn.output && <OutputBlock report={turn.output} title={t('workflow.stepOutput')} />}
            {actionable && <TurnActionForm
              key={`${ticketId}:${view.assignment_id}:${turn.step}:${turn.round}`}
              turn={turn}
              disabled={submitting || !!pollError}
              conflictMessage={turnConflict}
              onSubmit={handleSubmit}
            />}
          </div>
          {sessionId && <div className="dt-row-actions"><SessionButton variant="outline" sessionId={sessionId} /></div>}
        </li>
      })}
    </ul>}
    {view.lastOutput && <div className="dt-card dt-wf-last">
      <OutputBlock report={view.lastOutput} title={t('workflow.lastOutput')} />
    </div>}
  </Section>
}
