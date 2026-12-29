import { describe, expect, it } from 'vitest'
import { ZodError } from 'zod'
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

  it.each<[string, string]>([
    ['format 1', 'format: 1\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P, next: done }'],
    ['format string "2"', 'format: "2"\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P, next: done }'],
    ['missing format', 'name: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P, next: done }'],
    ['empty steps', 'format: 2\nname: A\ndescription: B\nsteps: []'],
    [
      '31 steps',
      `format: 2\nname: A\ndescription: B\nsteps:\n${Array.from({ length: 31 }, (_, i) =>
        `  - { id: s-${i + 1}, name: S${i + 1}, prompt: P, next: ${i === 30 ? 'done' : `s-${i + 2}`} }`).join('\n')}`,
    ],
    ['unknown top-level field', minimalYaml({ top: 'agent: claude' })],
    ['unknown limits field', minimalYaml({ limits: 'limits: { send_back: 1, retries: 2 }' })],
    ['unknown step field', minimalYaml({ step: '    next: done\n    agent: codex' })],
    ['unknown option field', minimalYaml({ step: '    options: { model: gpt-5 }\n    next: done' })],
    ['uppercase step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: Fix, name: A, prompt: P, next: done }'],
    ['underscore step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: fix_it, name: A, prompt: P, next: done }'],
    ['leading digit step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: 1fix, name: A, prompt: P, next: done }'],
    ['double hyphen step id', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: fix--it, name: A, prompt: P, next: done }'],
    ['reserved id done', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: done, name: A, prompt: P, next: dropped }'],
    ['reserved id dropped', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: dropped, name: A, prompt: P, next: done }'],
    ['blank prompt', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: "   ", next: done }'],
    ['blank label', minimalYaml({ step: '    branches:\n      - { label: "  ", end: done }' })],
    ['outer whitespace label', minimalYaml({ step: '    branches:\n      - { label: " ok ", end: done }' })],
    ['outer whitespace model_hint', minimalYaml({ step: '    options: { model_hint: " fast" }\n    next: done' })],
    ['both next and branches', minimalYaml({ step: '    next: done\n    branches:\n      - { label: ok, end: done }' })],
    ['neither next nor branches', 'format: 2\nname: A\ndescription: B\nsteps:\n  - { id: a, name: A, prompt: P }'],
    ['branch with both to and end', minimalYaml({ step: '    branches:\n      - { label: ok, to: start, end: done }' })],
    ['branch with neither to nor end', minimalYaml({ step: '    branches:\n      - { label: ok }' })],
    ['empty branches array', minimalYaml({ step: '    branches: []' })],
  ])('rejects invalid structure: %s', (_label, source) => {
    expect(() => parseWorkflowYaml(source)).toThrow(ZodError)
  })

  it.each<[string, string]>([
    ['parallel 0', minimalYaml({ limits: 'limits: { parallel: 0 }' })],
    ['parallel 13', minimalYaml({ limits: 'limits: { parallel: 13 }' })],
    ['send_back 0', minimalYaml({ limits: 'limits: { send_back: 0 }' })],
    ['send_back negative', minimalYaml({ limits: 'limits: { send_back: -1 }' })],
    ['send_back float', minimalYaml({ limits: 'limits: { send_back: 1.5 }' })],
    ['send_back quoted string', minimalYaml({ limits: 'limits: { send_back: "1" }' })],
    ['send_back unsafe integer', minimalYaml({ limits: 'limits: { send_back: 9007199254740992 }' })],
    ['max_rounds 0', minimalYaml({ limits: 'limits: { max_rounds: 0 }' })],
    ['max_rounds negative', minimalYaml({ limits: 'limits: { max_rounds: -2 }' })],
    ['max_rounds float', minimalYaml({ limits: 'limits: { max_rounds: 2.5 }' })],
    ['max_rounds quoted', minimalYaml({ limits: 'limits: { max_rounds: "3" }' })],
    ['max_rounds unsafe integer', minimalYaml({ limits: 'limits: { max_rounds: 9007199254740992 }' })],
    ['max_minutes 0', minimalYaml({ limits: 'limits: { max_minutes: 0 }' })],
    ['max_minutes negative', minimalYaml({ limits: 'limits: { max_minutes: -5 }' })],
    ['max_minutes float', minimalYaml({ limits: 'limits: { max_minutes: 0.5 }' })],
    ['max_minutes quoted', minimalYaml({ limits: 'limits: { max_minutes: "10" }' })],
    ['max_minutes unsafe integer', minimalYaml({ limits: 'limits: { max_minutes: 9007199254740992 }' })],
    ['branch limit 0', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: 0 }' })],
    ['branch limit negative', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: -1 }' })],
    ['branch limit float', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: 1.2 }' })],
    ['branch limit quoted', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: "1" }' })],
    ['branch limit unsafe integer', minimalYaml({ step: '    branches:\n      - { label: ok, end: done }\n      - { label: retry, to: start, limit: 9007199254740992 }' })],
    ['invalid mode', minimalYaml({ step: '    mode: manual\n    next: done' })],
    ['invalid output', minimalYaml({ step: '    output: json\n    next: done' })],
    ['invalid permission', minimalYaml({ step: '    options: { permission: full }\n    next: done' })],
    ['input mode with options', minimalYaml({ step: '    mode: input\n    options: { role: reviewer }\n    next: done' })],
    ['auto mode with input', minimalYaml({ step: '    mode: auto\n    input: { required: true }\n    next: done' })],
    ['review mode with input', minimalYaml({ step: '    mode: review\n    input: { placeholder: note }\n    next: done' })],
  ])('rejects invalid numeric, enum or mode/field combination: %s', (_label, source) => {
    expect(() => parseWorkflowYaml(source)).toThrow(ZodError)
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
