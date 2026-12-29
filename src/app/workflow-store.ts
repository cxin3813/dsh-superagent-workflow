/** SQLite persistence queries and row validation for workflow bindings, runs, and step attempts on the shared Store connection. */
import type { DatabaseSync } from 'node:sqlite'
import {
  Binding,
  Decision,
  Phase,
  ReportArgs,
  WorkflowConflictError,
  WorkflowCorruptError,
  decode,
  deserializePlan,
  encode,
  serializePlan,
  type Attempt,
  type Plan,
  type Run,
  type StepBinding,
  type WorkflowStore,
} from '../executor/workflow/contracts.ts'

const REVIEWS = new Set<Attempt['review']>(['none', 'pending', 'approved', 'sent_back'])

function parseJson(raw: unknown, label: string): unknown {
  if (typeof raw !== 'string') throw new WorkflowCorruptError(`${label} is not a JSON string`)
  try {
    return JSON.parse(raw)
  } catch (error) {
    throw new WorkflowCorruptError(`${label} contains malformed JSON`, { cause: error })
  }
}

/**
 * Persists workflow bindings, runs, and per-round step attempts on the `Store`'s single `DatabaseSync` connection.
 * Validates persisted JSON snapshots, router state invariants, cross-table completed references, and optimistic revisions.
 */
export class SqliteWorkflowStore implements WorkflowStore {
  constructor(private readonly db: DatabaseSync) {}

  /** Bind `ticketId` to an immutable workflow `plan` snapshot. */
  bind(ticketId: string, plan: Plan): void {
    this.db.prepare('INSERT INTO workflow_bindings (ticket_id, workflow_id, plan) VALUES (?, ?, ?)')
      .run(ticketId, plan.id, serializePlan(plan))
  }

  /** Fast non-throwing check for whether `ticketId` has a row in `workflow_bindings` (never parses JSON). */
  isBound(ticketId: string): boolean {
    return this.db.prepare('SELECT 1 FROM workflow_bindings WHERE ticket_id = ?').get(ticketId) !== undefined
  }

  /** Read the bound workflow `Plan` for `ticketId`, or `undefined` when unbound. */
  plan(ticketId: string): Plan | undefined {
    const row = this.db.prepare('SELECT workflow_id, plan FROM workflow_bindings WHERE ticket_id = ?').get(ticketId)
    if (!row) return undefined
    const plan = deserializePlan(parseJson(row.plan, `workflow_bindings(${ticketId}).plan`))
    if (plan.id !== String(row.workflow_id)) {
      throw new WorkflowCorruptError(`workflow_bindings(${ticketId}) workflow_id mismatch: "${String(row.workflow_id)}" vs "${plan.id}"`)
    }
    return plan
  }

  /** Load and validate a workflow `Run` by `assignmentId`, verifying `state.completed` against routed step rows. */
  get(assignmentId: string): Run | undefined {
    const row = this.db.prepare(`
      SELECT r.assignment_id, r.ticket_id, r.workflow_id, r.phase, r.revision, r.state, r.started_at, r.deadline, r.error, b.plan
      FROM workflow_runs r
      JOIN workflow_bindings b ON b.ticket_id = r.ticket_id AND b.workflow_id = r.workflow_id
      WHERE r.assignment_id = ?
    `).get(assignmentId)
    if (!row) return undefined
    const ticketId = String(row.ticket_id)
    const workflowId = String(row.workflow_id)
    const plan = deserializePlan(parseJson(row.plan, `workflow_bindings(${ticketId}).plan`))
    if (plan.id !== workflowId) {
      throw new WorkflowCorruptError(`workflow_runs(${assignmentId}) workflow_id mismatch: "${workflowId}" vs "${plan.id}"`)
    }
    let phase: Run['phase']
    try {
      phase = Phase.parse(row.phase)
    } catch (error) {
      throw new WorkflowCorruptError(`workflow_runs(${assignmentId}) invalid phase "${String(row.phase)}"`, { cause: error })
    }
    const state = decode(parseJson(row.state, `workflow_runs(${assignmentId}).state`), plan.definition)
    // Verify every completed entry references the matching routed attempt row for the same assignment and round.
    for (const [stepId, report] of state.completed) {
      const attempt = this.attempt(assignmentId, report.round)
      if (!attempt || attempt.step !== stepId || !attempt.routed) {
        throw new WorkflowCorruptError(
          `workflow_runs(${assignmentId}) completed step "${stepId}" round ${report.round} does not match a routed workflow_steps row`,
        )
      }
    }
    return {
      ticketId,
      assignmentId: String(row.assignment_id),
      plan,
      revision: Number(row.revision),
      phase,
      state,
      startedAt: Number(row.started_at),
      deadline: row.deadline === null || row.deadline === undefined ? null : Number(row.deadline),
      error: row.error === null || row.error === undefined ? null : String(row.error),
    }
  }

  /** Insert a newly started workflow `Run`. */
  insert(run: Run): void {
    this.db.prepare(`
      INSERT INTO workflow_runs (assignment_id, ticket_id, workflow_id, phase, revision, state, started_at, deadline, error)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      run.assignmentId,
      run.ticketId,
      run.plan.id,
      run.phase,
      run.revision,
      JSON.stringify(encode(run.state)),
      run.startedAt,
      run.deadline,
      run.error,
    )
  }

  /** Update a workflow `Run` with optimistic concurrency on `expectedRevision`, throwing `WorkflowConflictError` on mismatch. */
  save(run: Run, expectedRevision: number): void {
    const result = this.db.prepare(`
      UPDATE workflow_runs
      SET phase = ?, revision = revision + 1, state = ?, deadline = ?, error = ?
      WHERE assignment_id = ? AND revision = ?
    `).run(
      run.phase,
      JSON.stringify(encode(run.state)),
      run.deadline,
      run.error,
      run.assignmentId,
      expectedRevision,
    )
    if (Number(result.changes) !== 1) {
      throw new WorkflowConflictError(`Workflow run ${run.assignmentId} changed from revision ${expectedRevision}`)
    }
  }

  /** Load and validate a single step `Attempt` for `(assignmentId, round)`. */
  attempt(assignmentId: string, round: number): Attempt | undefined {
    const row = this.db.prepare(`
      SELECT assignment_id, round, step_id, binding, output, decision, review, routed, updated_at
      FROM workflow_steps
      WHERE assignment_id = ? AND round = ?
    `).get(assignmentId, round)
    if (!row) return undefined
    return this.decodeAttemptRow(row)
  }

  /** Return all step attempts for `assignmentId`, ordered by round ascending. */
  attempts(assignmentId: string): Attempt[] {
    const rows = this.db.prepare(`
      SELECT assignment_id, round, step_id, binding, output, decision, review, routed, updated_at
      FROM workflow_steps
      WHERE assignment_id = ?
      ORDER BY round ASC
    `).all(assignmentId)
    return rows.map(row => this.decodeAttemptRow(row))
  }

  /** Return the most recent routed step attempt for `assignmentId`, or `undefined` if none has settled yet. */
  latestRoutedAttempt(assignmentId: string): Attempt | undefined {
    const row = this.db.prepare(`
      SELECT assignment_id, round, step_id, binding, output, decision, review, routed, updated_at
      FROM workflow_steps
      WHERE assignment_id = ? AND routed = 1
      ORDER BY round DESC
      LIMIT 1
    `).get(assignmentId)
    return row ? this.decodeAttemptRow(row) : undefined
  }

  /** Upsert a step `Attempt`, storing absent JSON fields as SQL NULL. */
  put(attempt: Attempt): void {
    if (attempt.binding) {
      const b = attempt.binding
      if (b.assignmentId !== attempt.assignmentId || b.round !== attempt.round || b.step !== attempt.step) {
        throw new WorkflowCorruptError(
          `Step binding (${b.assignmentId}/${b.step}#${b.round}) does not match attempt key (${attempt.assignmentId}/${attempt.step}#${attempt.round})`,
        )
      }
    }
    this.db.prepare(`
      INSERT INTO workflow_steps (assignment_id, round, step_id, binding, output, decision, review, routed, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(assignment_id, round) DO UPDATE SET
        step_id = excluded.step_id,
        binding = excluded.binding,
        output = excluded.output,
        decision = excluded.decision,
        review = excluded.review,
        routed = excluded.routed,
        updated_at = excluded.updated_at
    `).run(
      attempt.assignmentId,
      attempt.round,
      attempt.step,
      attempt.binding ? JSON.stringify(Binding.parse(attempt.binding)) : null,
      attempt.output ? JSON.stringify(ReportArgs.parse(attempt.output)) : null,
      attempt.decision ? JSON.stringify(Decision.parse(attempt.decision)) : null,
      attempt.review,
      attempt.routed ? 1 : 0,
      attempt.updatedAt,
    )
  }

  /** Reverse-lookup a validated `StepBinding` by its DSH `sessionId`. */
  session(id: string): StepBinding | undefined {
    const row = this.db.prepare(`
      SELECT ws.assignment_id, ws.round, ws.step_id, ws.binding, wr.ticket_id
      FROM workflow_steps ws
      JOIN workflow_runs wr ON wr.assignment_id = ws.assignment_id
      WHERE ws.session_id = ?
    `).get(id)
    if (!row || row.binding === null || row.binding === undefined) return undefined
    let binding: StepBinding
    try {
      binding = Binding.parse(parseJson(row.binding, `workflow_steps(session=${id}).binding`))
    } catch (error) {
      throw new WorkflowCorruptError(`Invalid binding for workflow session "${id}"`, { cause: error })
    }
    if (
      binding.sessionId !== id
      || binding.assignmentId !== String(row.assignment_id)
      || binding.round !== Number(row.round)
      || binding.step !== String(row.step_id)
      || binding.ticketId !== String(row.ticket_id)
    ) {
      throw new WorkflowCorruptError(`Workflow session "${id}" binding does not match row keys`)
    }
    return binding
  }

  /** Return all non-null session IDs created under `assignmentId`, ordered by round ascending. */
  sessions(assignmentId: string): string[] {
    return this.db.prepare(`
      SELECT session_id FROM workflow_steps
      WHERE assignment_id = ? AND session_id IS NOT NULL
      ORDER BY round ASC
    `).all(assignmentId).map(row => String(row.session_id))
  }

  /** Return the latest run's `assignmentId` for `ticketId`, or `undefined` when no run exists yet. */
  latestAssignmentId(ticketId: string): string | undefined {
    const row = this.db.prepare(`
      SELECT assignment_id FROM workflow_runs
      WHERE ticket_id = ?
      ORDER BY started_at DESC, rowid DESC
      LIMIT 1
    `).get(ticketId)
    return row ? String(row.assignment_id) : undefined
  }

  /** Return `{ ticketId, assignmentId }` for every non-terminal workflow run, oldest first. */
  liveRunKeys(): { ticketId: string; assignmentId: string }[] {
    return this.db.prepare(`
      SELECT ticket_id, assignment_id FROM workflow_runs
      WHERE phase IN ('queued','executing','submitted','input','review')
      ORDER BY started_at ASC, rowid ASC
    `).all().map(row => ({ ticketId: String(row.ticket_id), assignmentId: String(row.assignment_id) }))
  }

  /** Return every distinct session ID recorded across all workflow steps (for shutdown cleanup). */
  allSessions(): string[] {
    return this.db.prepare('SELECT session_id FROM workflow_steps WHERE session_id IS NOT NULL ORDER BY rowid ASC')
      .all().map(row => String(row.session_id))
  }

  /** Return the latest non-null session ID for `ticketId` across its workflow runs, or `undefined` when none exists. */
  latestSessionForTicket(ticketId: string): string | undefined {
    const row = this.db.prepare(`
      SELECT ws.session_id FROM workflow_steps ws
      JOIN workflow_runs wr ON wr.assignment_id = ws.assignment_id
      WHERE wr.ticket_id = ? AND ws.session_id IS NOT NULL
      ORDER BY wr.started_at DESC, wr.rowid DESC, ws.round DESC
      LIMIT 1
    `).get(ticketId)
    return row ? String(row.session_id) : undefined
  }

  /** Return the latest non-null session ID for `assignmentId`, or `undefined` when none exists (e.g. input-only). */
  latestSessionForAssignment(assignmentId: string): string | undefined {
    const row = this.db.prepare(`
      SELECT session_id FROM workflow_steps
      WHERE assignment_id = ? AND session_id IS NOT NULL
      ORDER BY round DESC
      LIMIT 1
    `).get(assignmentId)
    return row ? String(row.session_id) : undefined
  }

  /** Mark a corrupted run row terminal (`failed`) directly without decoding its broken state JSON. */
  markCorrupt(assignmentId: string, error: string): void {
    this.db.prepare(`
      UPDATE workflow_runs SET phase = 'failed', revision = revision + 1, error = ?
      WHERE assignment_id = ? AND phase IN ('queued','executing','submitted','input','review')
    `).run(error.slice(0, 1000), assignmentId)
  }

  private decodeAttemptRow(row: Record<string, unknown>): Attempt {
    const assignmentId = String(row.assignment_id)
    const round = Number(row.round)
    const step = String(row.step_id)
    const review = String(row.review) as Attempt['review']
    if (!REVIEWS.has(review)) {
      throw new WorkflowCorruptError(`workflow_steps(${assignmentId}#${round}) invalid review "${review}"`)
    }
    let binding: StepBinding | null = null
    if (row.binding !== null && row.binding !== undefined) {
      try {
        binding = Binding.parse(parseJson(row.binding, `workflow_steps(${assignmentId}#${round}).binding`))
      } catch (error) {
        throw new WorkflowCorruptError(`workflow_steps(${assignmentId}#${round}) invalid binding`, { cause: error })
      }
      if (binding.assignmentId !== assignmentId || binding.round !== round || binding.step !== step) {
        throw new WorkflowCorruptError(`workflow_steps(${assignmentId}#${round}) binding does not match row key`)
      }
    }
    let output: Attempt['output'] = null
    if (row.output !== null && row.output !== undefined) {
      try {
        output = ReportArgs.parse(parseJson(row.output, `workflow_steps(${assignmentId}#${round}).output`))
      } catch (error) {
        throw new WorkflowCorruptError(`workflow_steps(${assignmentId}#${round}) invalid output`, { cause: error })
      }
    }
    let decision: Attempt['decision'] = null
    if (row.decision !== null && row.decision !== undefined) {
      try {
        decision = Decision.parse(parseJson(row.decision, `workflow_steps(${assignmentId}#${round}).decision`))
      } catch (error) {
        throw new WorkflowCorruptError(`workflow_steps(${assignmentId}#${round}) invalid decision`, { cause: error })
      }
    }
    return {
      assignmentId,
      step,
      round,
      binding,
      output,
      decision,
      review,
      routed: Number(row.routed) === 1,
      updatedAt: Number(row.updated_at),
    }
  }
}
