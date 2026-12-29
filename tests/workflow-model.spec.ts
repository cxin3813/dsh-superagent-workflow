import { describe, expect, it } from 'vitest'
import { allowedPath } from '../src/workflow/model.ts'
import { WorkflowSchema, type WorkflowInput } from '../src/workflow/schema.ts'

function baseWorkflow(steps: WorkflowInput['steps'], limits?: WorkflowInput['limits']): WorkflowInput {
  return {
    format: 2,
    name: 'Model test',
    description: 'Graph invariants',
    ...(limits ? { limits } : {}),
    steps,
  }
}

function issuePaths(input: unknown): (string | number)[][] {
  const result = WorkflowSchema.safeParse(input)
  expect(result.success).toBe(false)
  return result.success ? [] : result.error.issues.map(issue => issue.path.filter(
    (segment): segment is string | number => typeof segment === 'string' || typeof segment === 'number',
  ))
}

describe('workflow model & graph invariants', () => {
  it.each(['docs', 'src/**', 'src/**/*.test.ts', 'a?.ts', 'packages/a-b/file.ts'])(
    'accepts valid allowed_paths pattern: %s',
    pattern => {
      expect(allowedPath(pattern)).toBe(true)
      const result = WorkflowSchema.safeParse(baseWorkflow([
        { id: 'fix', name: 'Fix', prompt: 'Fix', options: { allowed_paths: [pattern] }, next: 'done' },
      ]))
      expect(result.success).toBe(true)
    },
  )

  it.each([
    '',
    ' ',
    ' src/a.ts',
    'src/a.ts ',
    '/etc/passwd',
    'C:/repo/a.ts',
    'C:\\repo\\a.ts',
    '//server/share/a.ts',
    '\\\\server\\share\\a.ts',
    'src\\a.ts',
    'src/\0a.ts',
    '../x',
    'a/../b',
    './a',
    'a//b',
    'docs/',
    '!a',
    '~a',
    '~/a',
    '{a,b}',
    'a**b',
    'src/a**',
  ])('rejects invalid allowed_paths pattern %j and locates the item', pattern => {
    expect(allowedPath(pattern)).toBe(false)
    const result = WorkflowSchema.safeParse(baseWorkflow([
      { id: 'fix', name: 'Fix', prompt: 'Fix', options: { allowed_paths: ['src/**', pattern] }, next: 'done' },
    ]))
    expect(result.success).toBe(false)
    if (!result.success) {
      const flatPaths = result.error.issues.flatMap(issue => {
        if (issue.code === 'invalid_union') {
          return issue.errors.flatMap(branch => branch.map(inner => inner.path))
        }
        return [issue.path]
      })
      expect(flatPaths).toContainEqual(['steps', 0, 'options', 'allowed_paths', 1])
    }
  })

  it('rejects empty allowed_paths array', () => {
    const result = WorkflowSchema.safeParse(baseWorkflow([
      { id: 'fix', name: 'Fix', prompt: 'Fix', options: { allowed_paths: [] }, next: 'done' },
    ]))
    expect(result.success).toBe(false)
  })

  it('rejects duplicate ids, labels, targets, choices, review_of, and allowed_paths', () => {
    expect(issuePaths(baseWorkflow([
      { id: 'dup', name: 'A', prompt: 'P', next: 'done' },
      { id: 'dup', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 1, 'id'])

    expect(issuePaths(baseWorkflow([
      {
        id: 'a', name: 'A', prompt: 'P',
        branches: [
          { label: 'ok', end: 'done' },
          { label: 'ok', end: 'dropped' },
        ],
      },
    ]))).toContainEqual(['steps', 0, 'branches', 1, 'label'])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: ['b', 'b'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'next', 1])

    expect(issuePaths(baseWorkflow([
      {
        id: 'a', name: 'A', prompt: 'P',
        branches: [{ label: 'fork', to: ['b', 'b'] }],
      },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'branches', 0, 'to', 1])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', mode: 'input', input: { choices: ['x', 'x'] }, next: 'done' },
    ]))).toContainEqual(['steps', 0, 'input', 'choices', 1])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'b' },
      { id: 'b', name: 'B', prompt: 'P', options: { review_of: ['a', 'a'] }, next: 'done' },
    ]))).toContainEqual(['steps', 1, 'options', 'review_of', 1])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', options: { allowed_paths: ['src/**', 'src/**'] }, next: 'done' },
    ]))).toContainEqual(['steps', 0, 'options', 'allowed_paths', 1])
  })

  it('rejects single-element and empty parallel fan-out targets', () => {
    for (const bad of [[], ['b']] as unknown as string[][]) {
      expect(WorkflowSchema.safeParse(baseWorkflow([
        { id: 'a', name: 'A', prompt: 'P', next: bad },
        { id: 'b', name: 'B', prompt: 'P', next: 'done' },
      ])).success).toBe(false)

      expect(WorkflowSchema.safeParse(baseWorkflow([
        { id: 'a', name: 'A', prompt: 'P', branches: [{ label: 'go', to: bad }] },
        { id: 'b', name: 'B', prompt: 'P', next: 'done' },
      ])).success).toBe(false)
    }
  })

  it('rejects dangling targets in next, branches.to, and parallel arrays with exact paths', () => {
    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'ghost' },
    ]))).toContainEqual(['steps', 0, 'next'])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', branches: [{ label: 'go', to: 'ghost' }] },
    ]))).toContainEqual(['steps', 0, 'branches', 0, 'to'])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: ['b', 'ghost'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'next', 1])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', branches: [{ label: 'fork', to: ['b', 'ghost'] }] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'branches', 0, 'to', 1])
  })

  it('rejects parallel arrays containing reserved end or backward/self members', () => {
    expect(WorkflowSchema.safeParse(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: ['b', 'done'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ])).success).toBe(false)

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'b' },
      { id: 'b', name: 'B', prompt: 'P', branches: [{ label: 'mix', to: ['a', 'c'] }] },
      { id: 'c', name: 'C', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 1, 'branches', 0, 'to', 0])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: ['a', 'b'] },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'next', 0])
  })

  it('rejects islands, next cycles, and back-only graphs without an end path', () => {
    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'done' },
      { id: 'island', name: 'Island', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 1, 'id'])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'a' },
    ]))).toContainEqual(['steps', 0, 'next'])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'b' },
      { id: 'b', name: 'B', prompt: 'P', next: 'a' },
    ]))).toContainEqual(['steps', 1, 'next'])

    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', next: 'b' },
      { id: 'b', name: 'B', prompt: 'P', branches: [{ label: 'loop', to: 'a' }] },
    ]))).toContainEqual(['steps', 1, 'id'])
  })

  it('accepts valid multi-exit, bounded self-back, and cross-step rework workflows', () => {
    const graph = WorkflowSchema.parse(baseWorkflow([
      {
        id: 'work', name: 'Work', prompt: 'Work',
        branches: [
          { label: 'retry', to: 'work', limit: 2 },
          { label: 'next', to: 'review' },
          { label: 'cancel', end: 'dropped' },
        ],
      },
      {
        id: 'review', name: 'Review', prompt: 'Review',
        options: { review_of: ['work'] },
        branches: [
          { label: 'pass', end: 'done' },
          { label: 'rework', to: 'work' },
        ],
      },
    ], { send_back: 4 }))

    expect(graph.nodes.get('work')!.routes.get('retry')).toEqual({ kind: 'back', target: 'work', limit: 2 })
    expect(graph.nodes.get('review')!.routes.get('rework')).toEqual({ kind: 'back', target: 'work', limit: 4 })
  })

  it('rejects limit on forward, end, and parallel branches', () => {
    expect(issuePaths(baseWorkflow([
      {
        id: 'a', name: 'A', prompt: 'P',
        branches: [{ label: 'go', to: 'b', limit: 1 }],
      },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'branches', 0, 'limit'])

    expect(WorkflowSchema.safeParse(baseWorkflow([
      {
        id: 'a', name: 'A', prompt: 'P',
        branches: [{ label: 'end', end: 'done', limit: 1 } as never],
      },
    ])).success).toBe(false)

    expect(issuePaths(baseWorkflow([
      {
        id: 'a', name: 'A', prompt: 'P',
        branches: [{ label: 'fork', to: ['b', 'c'], limit: 1 }],
      },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
      { id: 'c', name: 'C', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'branches', 0, 'limit'])
  })

  it('rejects back edge jumping across unrelated parallel arms', () => {
    expect(issuePaths(baseWorkflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['left', 'right'] },
      { id: 'left', name: 'Left', prompt: 'P', next: 'done' },
      {
        id: 'right', name: 'Right', prompt: 'P',
        branches: [
          { label: 'ok', end: 'done' },
          { label: 'jump', to: 'left' },
        ],
      },
    ]))).toContainEqual(['steps', 2, 'branches', 1, 'to'])
  })

  it('validates review_of targets and deduplicates incoming edges across multiple labels', () => {
    // Unknown review_of
    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', options: { review_of: ['ghost'] }, next: 'done' },
    ]))).toContainEqual(['steps', 0, 'options', 'review_of', 0])

    // Self review_of
    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', options: { review_of: ['a'] }, next: 'done' },
    ]))).toContainEqual(['steps', 0, 'options', 'review_of', 0])

    // Future successor review_of
    expect(issuePaths(baseWorkflow([
      { id: 'a', name: 'A', prompt: 'P', options: { review_of: ['b'] }, next: 'b' },
      { id: 'b', name: 'B', prompt: 'P', next: 'done' },
    ]))).toContainEqual(['steps', 0, 'options', 'review_of', 0])

    // Sibling arm review_of
    expect(issuePaths(baseWorkflow([
      { id: 'fork', name: 'Fork', prompt: 'P', next: ['left', 'right'] },
      { id: 'left', name: 'Left', prompt: 'P', next: 'done' },
      { id: 'right', name: 'Right', prompt: 'P', options: { review_of: ['left'] }, next: 'done' },
    ]))).toContainEqual(['steps', 2, 'options', 'review_of', 0])

    // Input step review_of
    expect(issuePaths(baseWorkflow([
      { id: 'ask', name: 'Ask', prompt: 'P', mode: 'input', next: 'review' },
      { id: 'review', name: 'Review', prompt: 'P', options: { review_of: ['ask'] }, next: 'done' },
    ]))).toContainEqual(['steps', 1, 'options', 'review_of', 0])

    // Valid multi-ancestor review_of + two labels to the same target deduplicated in incoming/outgoing
    const valid = WorkflowSchema.parse(baseWorkflow([
      {
        id: 'plan', name: 'Plan', prompt: 'P',
        branches: [
          { label: 'fast', to: 'build' },
          { label: 'careful', to: 'build' },
        ],
      },
      { id: 'build', name: 'Build', prompt: 'P', next: 'review' },
      { id: 'review', name: 'Review', prompt: 'P', options: { review_of: ['plan', 'build'] }, next: 'done' },
    ]))
    expect(valid.nodes.get('plan')!.outgoing).toEqual(['build'])
    expect(valid.nodes.get('build')!.incoming).toEqual(['plan'])
    expect(valid.nodes.get('review')!.step.options?.review_of).toEqual(['plan', 'build'])
  })
})
