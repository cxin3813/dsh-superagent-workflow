import type { Draft } from '../../src/app/workflow-library.ts'

export const INPUT_DRAFT: Draft = {
  yaml: `format: 2
name: Request check
description: Wait for an operator
steps:
  - id: ask
    name: Ask
    mode: input
    prompt: Proceed?
    next: done
`,
  cap: 'read-only',
  candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
}

export const approvalOf = ({ revision, version, sha256, specSha256 }: {
  revision: number; version: number; sha256: string; specSha256: string
}) => ({ revision, version, sha256, specSha256 })
