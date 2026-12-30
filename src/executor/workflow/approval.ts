/** Integrity evidence shared by the approval library and the executor. */
import { createHash } from 'node:crypto'

export const sha256 = (text: string): string => createHash('sha256').update(text, 'utf8').digest('hex')

export type IntegrityCode = 'notApproved' | 'hashMismatch' | 'corruptSnapshot'
export type WorkflowLibraryCode = IntegrityCode
  | 'invalidRequest' | 'invalidWorkflow' | 'workflowNotFound' | 'sourceNotFound' | 'revisionConflict'
  | 'duplicateId' | 'sourceInUse' | 'workflowInUse' | 'approvalConflict'
export interface WorkflowIssue { path: string; message: string }

/** Presents a workflow management or execution refusal without exposing internal storage errors. */
export class WorkflowLibraryError extends Error {
  constructor(
    readonly status: 400 | 404 | 409,
    readonly code: WorkflowLibraryCode,
    message: string,
    readonly issues?: WorkflowIssue[],
    readonly currentRevision?: number,
  ) { super(message) }
}

export function refused(code: IntegrityCode, message: string): WorkflowLibraryError {
  return new WorkflowLibraryError(409, code, message)
}

export interface LibraryProof { key: string; version: number; sha256: string; specSha256: string }
