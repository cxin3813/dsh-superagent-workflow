import { describe, expect, it } from 'vitest'
import { ZodError, type z } from 'zod'
import { parseWorkflowYaml, WorkflowSchema } from '../src/workflow/schema.ts'

const SECTION_3_YAML = `
format: 2
name: 双路核对
description: 修改后并行检查，再独立评审
limits: { send_back: 3, parallel: 2, max_rounds: 8 }
steps:
  - id: fix
    name: 修改
    prompt: 修复缺陷
    options:
      allowed_paths: ["src/**", "tests/**/*.spec.ts"]
    next: [types, unit]
  - { id: types, name: 类型, prompt: 核对类型, next: review }
  - { id: unit, name: 测试, prompt: 核对用例, next: review }
  - id: review
    name: 评审
    prompt: 根据两份结果作判断
    options: { review_of: [fix], model_hint: careful, permission: read-only }
    branches:
      - { label: 通过, end: done }
      - { label: 返工, to: fix, limit: 1 }
      - { label: 放弃, end: dropped }
`

function minimalYaml(overrides: {
  top?: string
  limits?: string
  step?: string
} = {}): string {
  return [
    'format: 2',
    'name: Minimal',
    'description: Single step workflow',
    overrides.top ?? '',
    overrides.limits ?? '',
    'steps:',
    '  - id: start',
    '    name: Start',
    '    prompt: Do the work',
    overrides.step ?? '    next: done',
  ].filter(Boolean).join('\n')
}

describe('workflow schema & YAML decoding', () => {
  it('parses the Section 3 acceptance workflow verbatim with defaults', () => {
    const graph = parseWorkflowYaml(SECTION_3_YAML)
    expect(graph.entry).toBe('fix')
    expect([...graph.nodes.keys()]).toEqual(['fix', 'types', 'unit', 'review'])
    expect(graph.definition.name).toBe('双路核对')
    expect(graph.definition.limits).toEqual({ send_back: 3, parallel: 2, max_rounds: 8 })

    const fix = graph.nodes.get('fix')!
    expect(fix.step.mode).toBe('auto')
    expect(fix.step.output).toBe('note')
    expect(fix.step.prompt).toBe('修复缺陷')
    expect(fix.routes.get(undefined)).toEqual({ kind: 'forward', targets: ['types', 'unit'] })

    const review = graph.nodes.get('review')!
    expect(review.incoming).toEqual(['types', 'unit'])
    expect(review.routes.get('通过')).toEqual({ kind: 'end', end: 'done' })
    expect(review.routes.get('返工')).toEqual({ kind: 'back', target: 'fix', limit: 1 })
    expect(review.routes.get('放弃')).toEqual({ kind: 'end', end: 'dropped' })
  })

  it('fills default limits, mode, output and preserves multiline prompts', () => {
    const omittedLimits = parseWorkflowYaml(minimalYaml())
    expect(omittedLimits.definition.limits).toEqual({ send_back: 3, parallel: 3 })
    expect(omittedLimits.nodes.get('start')!.step.mode).toBe('auto')
    expect(omittedLimits.nodes.get('start')!.step.output).toBe('note')

    const emptyLimits = parseWorkflowYaml(minimalYaml({ limits: 'limits: {}' }))
    expect(emptyLimits.definition.limits).toEqual({ send_back: 3, parallel: 3 })

    const multiline = parseWorkflowYaml(`
format: 2
name: Multi
description: Multiline prompt
steps:
  - id: ask
    name: Ask
    mode: input
    output: document
    prompt: |
      Line one
        Indented two
    input:
      placeholder: Enter details
      allow_attachments: true
      required: true
      choices: [Yes, No]
    next: done
`)
    const ask = multiline.nodes.get('ask')!.step
    expect(ask.mode).toBe('input')
    expect(ask.output).toBe('document')
    expect(ask.prompt).toBe('Line one\n  Indented two\n')
    expect(ask.input?.choices).toEqual(['Yes', 'No'])
  })

  it('accepts an explicit %YAML 1.2 directive and 30 steps', () => {
    const steps = Array.from({ length: 30 }, (_, index) => {
      const id = `s-${index + 1}`
      const next = index === 29 ? 'done' : `s-${index + 2}`
      return `  - { id: ${id}, name: Step ${index + 1}, prompt: Work ${index + 1}, next: ${next} }`
    }).join('\n')
    const graph = parseWorkflowYaml(`%YAML 1.2\n---\nformat: 2\nname: Thirty\ndescription: Max steps\nsteps:\n${steps}\n`)
    expect(graph.nodes.size).toBe(30)
    expect(graph.entry).toBe('s-1')
  })

  it('accepts parallel boundary values 1 and 12', () => {
    expect(parseWorkflowYaml(minimalYaml({ limits: 'limits: { parallel: 1 }' })).definition.limits.parallel).toBe(1)
    expect(parseWorkflowYaml(minimalYaml({ limits: 'limits: { parallel: 12 }' })).definition.limits.parallel).toBe(12)
  })

  it('distinguishes empty/blank YAML (ZodError) from YAML decode errors (SyntaxError)', () => {
    expect(() => parseWorkflowYaml('')).toThrow(ZodError)
    expect(() => parseWorkflowYaml('   \n# comment only\n')).toThrow(ZodError)

    const decodeFailures: [string, string][] = [
      ['bad indentation', 'format: 2\nname: A\n description: B\n'],
      ['duplicate key', `${minimalYaml()}\nname: Duplicate\n`],
      ['multiple documents', `${minimalYaml()}\n---\nformat: 2\n`],
      ['unknown tag', 'format: 2\nname: !custom Bad\ndescription: Desc\nsteps: []\n'],
      ['alias expansion', 'anchor: &a Start\nformat: 2\nname: *a\ndescription: Desc\nsteps: []\n'],
      ['YAML 1.1 directive', `%YAML 1.1\n---\n${minimalYaml()}`],
      ['YAML 1.3 directive', `%YAML 1.3\n---\n${minimalYaml()}`],
    ]
    for (const [, source] of decodeFailures) {
      let caught: unknown
      try { parseWorkflowYaml(source) } catch (error) { caught = error }
      expect(caught).toBeInstanceOf(SyntaxError)
      expect(caught).not.toBeInstanceOf(ZodError)
    }

    let dupError: unknown
    try { parseWorkflowYaml(`${minimalYaml()}\nname: Duplicate\n`) } catch (error) { dupError = error }
    expect(dupError).toBeInstanceOf(SyntaxError)
    expect((dupError as SyntaxError).message).toContain('DUPLICATE_KEY')
    expect((dupError as SyntaxError).message).toMatch(/line \d+, col \d+/)
    expect((dupError as SyntaxError).cause).toBeDefined()
  })

  it('enforces the exact 256 KiB UTF-8 byte size ceiling', () => {
    const prefix = 'format: 2\nname: Size\ndescription: Byte check\nsteps:\n  - id: a\n    name: A\n    prompt: "'
    const suffix = '"\n    next: done\n'
    const baseBytes = Buffer.byteLength(prefix + suffix, 'utf8')
    const maxBytes = 256 * 1024
    const remaining = maxBytes - baseBytes
    // Mix 3-byte UTF-8 characters with ASCII so UTF-8 byte length differs from string length.
    const multiCount = Math.floor(remaining / 3)
    const padAscii = remaining - multiCount * 3
    const exact = prefix + '中'.repeat(multiCount) + 'a'.repeat(padAscii) + suffix
    expect(Buffer.byteLength(exact, 'utf8')).toBe(maxBytes)
    expect(parseWorkflowYaml(exact).entry).toBe('a')

    const overByOne = prefix + '中'.repeat(multiCount) + 'a'.repeat(padAscii + 1) + suffix
    expect(Buffer.byteLength(overByOne, 'utf8')).toBe(maxBytes + 1)
    expect(() => parseWorkflowYaml(overByOne)).toThrow(SyntaxError)
  })

function flattenZodIssues(issues: readonly z.core.$ZodIssue[], prefix: (string | number)[] = []): {
  path: (string | number)[]
  code: string
  message: string
  keys?: readonly string[]
}[] {
  return issues.flatMap(issue => {
    const segs = issue.path.filter((s): s is string | number => typeof s === 'string' || typeof s === 'number')
    const full = [...prefix, ...segs]
    const entry = {
      path: full,
      code: issue.code,
      message: issue.message,
      ...('keys' in issue && Array.isArray(issue.keys) ? { keys: issue.keys as readonly string[] } : {}),
    }
    if (issue.code === 'invalid_union' && 'errors' in issue) {
      return [entry, ...issue.errors.flatMap(branch => flattenZodIssues(branch, full))]
    }
    return [entry]
  })
}

function expectZodFailure(source: string, expectedPath: (string | number)[], expectedMatch?: { code?: string; message?: string | RegExp; key?: string }) {
  let caught: unknown
  try {
    parseWorkflowYaml(source)
  } catch (error) {
    caught = error
  }
  expect(caught).toBeInstanceOf(ZodError)
  const flattened = flattenZodIssues((caught as ZodError).issues)
  const matching = flattened.filter(item =>
    item.path.length === expectedPath.length && item.path.every((seg, i) => seg === expectedPath[i]),
  )
  expect(matching.length).toBeGreaterThan(0)
  if (expectedMatch?.code) {
    expect(matching.some(item => item.code === expectedMatch.code)).toBe(true)
  }
  if (expectedMatch?.message !== undefined) {
    const matcher = expectedMatch.message
    expect(matching.some(item => typeof matcher === 'string' ? item.message.includes(matcher) : matcher.test(item.message))).toBe(true)
  }
  if (expectedMatch?.key) {
    expect(matching.some(item => item.keys?.includes(expectedMatch.key!))).toBe(true)
  }
}

  it.each<[string, string, (string | number)[], { code?: string; message?: string | RegExp; key?: string }?]>([
    ['format 1', 'format: 1\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P, next: done }', ['format'], { code: 'invalid_value' }],
    ['format string "2"', 'format: "2"\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P, next: done }', ['format'], { code: 'invalid_value' }],
    ['missing format', 'name: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P, next: done }', ['format'], { code: 'invalid_value' }],
    ['empty steps', 'format: 2\nname: A\ndescription: B\nsteps: []', ['steps'], { code: 'too_small' }],
    [
      '31 steps',
      `format: 2\nname: A\ndescription: B\nsteps:\n${Array.from({ length: 31 }, (_, i) =>
        `  - { id: s-${i + 1}, name: S${i + 1}, prompt: P, next: ${i === 30 ? 'done' : `s-${i + 2}`} }`).join('\n')}`,
      ['steps'],
      { code: 'too_big' },
    ],
    ['unknown top-level field', minimalYaml({ top: 'agent: claude' }), [], { code: 'unrecognized_keys', key: 'agent' }],
    ['unknown limits field', minimalYaml({ limits: 'limits: { send_back: 1, retries: 2 }' }), ['limits'], { code: 'unrecognized_keys', key: 'retries' }],
    ['unknown step field', minimalYaml({ step: '    next: done\n    agent: codex' }), ['steps', 0], { code: 'unrecognized_keys', key: 'agent' }],
    ['unknown option field', minimalYaml({ step: '    options: { model: gpt-5 }\n    next: done' }), ['steps', 0, 'options'], { code: 'unrecognized_keys', key: 'model' }],
    ['uppercase step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: Fix, name: A, prompt: P, next: done }', ['steps', 0, 'id'], { code: 'invalid_format' }],
    ['underscore step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: fix_it, name: A, prompt: P, next: done }', ['steps', 0, 'id'], { code: 'invalid_format' }],
    ['leading digit step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: 1fix, name: A, prompt: P, next: done }', ['steps', 0, 'id'], { code: 'invalid_format' }],
    ['double hyphen step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: fix--it, name: A, prompt: P, next: done }', ['steps', 0, 'id'], { code: 'invalid_format' }],
    ['reserved id done', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: done, name: A, prompt: P, next: dropped }', ['steps', 0, 'id'], { message: 'Reserved end' }],
    ['reserved id dropped', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: dropped, name: A, prompt: P, next: done }', ['steps', 0, 'id'], { message: 'Reserved end' }],
    ['blank prompt', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: "   ", next: done }', ['steps', 0, 'prompt'], { message: 'Blank text' }],
    ['blank label', minimalYaml({ step: '    branches:\n      - { label: "  ", end: done }' }), ['steps', 0, 'branches', 0, 'label'], { message: 'Blank text' }],
    ['outer whitespace label', minimalYaml({ step: '    branches:\n      - { label: " ok ", end: done }' }), ['steps', 0, 'branches', 0, 'label'], { message: 'Outer whitespace' }],
    ['outer whitespace model_hint', minimalYaml({ step: '    options: { model_hint: " fast" }\n    next: done' }), ['steps', 0, 'options', 'model_hint'], { message: 'Outer whitespace' }],
    ['both next and branches', minimalYaml({ step: '    next: done\n    branches:\n      - { label: ok, end: done }' }), ['steps', 0], { code: 'unrecognized_keys' }],
    ['neither next nor branches', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P }', ['steps', 0], { code: 'invalid_union' }],
    ['branch with both to and end', minimalYaml({ step: '    branches:\n      - { label: ok, to: start, end: done }' }), ['steps', 0, 'branches', 0], { code: 'unrecognized_keys' }],
    ['branch with neither to nor end', minimalYaml({ step: '    branches:\n      - { label: ok }' }), ['steps', 0, 'branches', 0], { code: 'invalid_union' }],
    ['empty branches array', minimalYaml({ step: '    branches: []' }), ['steps', 0, 'branches'], { code: 'too_small' }],
  ])('rejects invalid structure: %s', (_label, source, path, match) => {
    expectZodFailure(source, path, match)
  })

  it.each<[string, string, (string | number)[], { code?: string; message?: string | RegExp }?]>([
    ['parallel 0', minimalYaml({ limits: 'limits: { parallel: 0 }' }), ['limits', 'parallel'], { code: 'too_small' }],
    ['parallel 13', minimalYaml({ limits: 'limits: { parallel: 13 }' }), ['limits', 'parallel'], { code: 'too_big' }],
    ['send_back 0', minimalYaml({ limits: 'limits: { send_back: 0 }' }), ['limits', 'send_back'], { code: 'too_small' }],
    ['send_back negative', minimalYaml({ limits: 'limits: { send_back: -1 }' }), ['limits', 'send_back'], { code: 'too_small' }],
    ['send_back float', minimalYaml({ limits: 'limits: { send_back: 1.5 }' }), ['limits', 'send_back'], { code: 'invalid_type' }],
    ['send_back quoted string', minimalYaml({ limits: 'limits: { send_back: "1" }' }), ['limits', 'send_back'], { code: 'invalid_type' }],
    ['send_back unsafe integer', minimalYaml({ limits: 'limits: { send_back: 9007199254740992 }' }), ['limits', 'send_back'], { code: 'too_big' }],
    ['max_rounds 0', minimalYaml({ limits: 'limits: { max_rounds: 0 }' }), ['limits', 'max_rounds'], { code: 'too_small' }],
    ['max_rounds negative', minimalYaml({ limits: 'limits: { max_rounds: -2 }' }), ['limits', 'max_rounds'], { code: 'too_small' }],
    ['max_rounds float', minimalYaml({ limits: 'limits: { max_rounds: 2.5 }' }), ['limits', 'max_rounds'], { code: 'invalid_type' }],
    ['max_rounds quoted', minimalYaml({ limits: 'limits: { max_rounds: "3" }' }), ['limits', 'max_rounds'], { code: 'invalid_type' }],
    ['max_rounds unsafe integer', minimalYaml({ limits: 'limits: { max_rounds: 9007199254740992 }' }), ['limits', 'max_rounds'], { code: 'too_big' }],
    ['max_minutes 0', minimalYaml({ limits: 'limits: { max_minutes: 0 }' }), ['limits', 'max_minutes'], { code: 'too_small' }],
    ['max_minutes negative', minimalYaml({ limits: 'limits: { max_minutes: -5 }' }), ['limits', 'max_minutes'], { code: 'too_small' }],
    ['max_minutes float', minimalYaml({ limits: 'limits: { max_minutes: 0.5 }' }), ['limits', 'max_minutes'], { code: 'invalid_type' }],
    ['max_minutes quoted', minimalYaml({ limits: 'limits: { max_minutes: "10" }' }), ['limits', 'max_minutes'], { code: 'invalid_type' }],
    ['max_minutes unsafe integer', minimalYaml({ limits: 'limits: { max_minutes: 9007199254740992 }' }), ['limits', 'max_minutes'], { code: 'too_big' }],
    ['branch limit 0', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: 0 }' }), ['steps', 0, 'branches', 1, 'limit'], { code: 'too_small' }],
    ['branch limit negative', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: -1 }' }), ['steps', 0, 'branches', 1, 'limit'], { code: 'too_small' }],
    ['branch limit float', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: 1.2 }' }), ['steps', 0, 'branches', 1, 'limit'], { code: 'invalid_type' }],
    ['branch limit quoted', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: "1" }' }), ['steps', 0, 'branches', 1, 'limit'], { code: 'invalid_type' }],
    ['branch limit unsafe integer', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: 9007199254740992 }' }), ['steps', 0, 'branches', 1, 'limit'], { code: 'too_big' }],
    ['invalid mode', minimalYaml({ step: '    mode: manual\n    next: done' }), ['steps', 0, 'mode'], { code: 'invalid_value' }],
    ['invalid output', minimalYaml({ step: '    output: json\n    next: done' }), ['steps', 0, 'output'], { code: 'invalid_value' }],
    ['invalid permission', minimalYaml({ step: '    options: { permission: full }\n    next: done' }), ['steps', 0, 'options', 'permission'], { code: 'invalid_value' }],
    ['input mode with options', minimalYaml({ step: '    mode: input\n    options: { role: reviewer }\n    next: done' }), ['steps', 0, 'options'], { code: 'custom', message: 'Input steps cannot declare options' }],
    ['auto mode with input', minimalYaml({ step: '    mode: auto\n    input: { required: true }\n    next: done' }), ['steps', 0, 'input'], { code: 'custom', message: 'Only input steps may declare input' }],
    ['review mode with input', minimalYaml({ step: '    mode: review\n    input: { placeholder: note }\n    next: done' }), ['steps', 0, 'input'], { code: 'custom', message: 'Only input steps may declare input' }],
  ])('rejects invalid numeric, enum or mode/field combination: %s', (_label, source, path, match) => {
    expectZodFailure(source, path, match)
  })

  it('validates decoded unknown objects through WorkflowSchema.parse', () => {
    const graph = WorkflowSchema.parse({
      format: 2,
      name: 'Direct',
      description: 'Object input',
      steps: [{ id: 'only', name: 'Only', prompt: 'Run', next: 'done' }],
    })
    expect(graph.entry).toBe('only')
    expect(graph.definition.limits).toEqual({ send_back: 3, parallel: 3 })
  })
})
