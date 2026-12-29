/** Synchronous Executor dispatcher routing Engine commands between the default DSH executor and an optional workflow branch. */
import type { Assignment, Executor, Ticket } from '../core/index.ts'

export interface WorkflowBranch {
  readonly executor: Executor
  readonly matches: (ticketId: string, assignmentId: string) => boolean
}

/** Routes each synchronous Engine command to its assignment's executor. */
export class DispatchingExecutor implements Executor {
  constructor(
    private readonly dsh: Executor,
    private readonly workflow?: WorkflowBranch,
  ) {}

  private target(ticket: Ticket, assignment: Assignment): Executor {
    const branch = this.workflow
    return branch?.matches(ticket.id, assignment.id) ? branch.executor : this.dsh
  }

  start(ticket: Ticket, assignment: Assignment): void {
    this.target(ticket, assignment).start(ticket, assignment)
  }

  deliver(ticket: Ticket, assignment: Assignment): void {
    this.target(ticket, assignment).deliver(ticket, assignment)
  }

  stop(ticket: Ticket, assignment: Assignment, reason: string): void {
    this.target(ticket, assignment).stop(ticket, assignment, reason)
  }
}
