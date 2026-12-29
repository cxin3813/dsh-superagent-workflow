/** Format 2 workflow YAML parser and strict Zod v4 schema validation. */
import { z } from 'zod'
import { LineCounter, parseDocument, type YAMLError } from 'yaml'
import { allowedPath, inspectGraph } from './model.ts'

const MAX_YAML_BYTES = 256 * 1024

const text = z.string().refine(s => s.trim().length > 0, 'Blank text')
const keyText = text.refine(s => s === s.trim(), 'Outer whitespace')
const id = z.string().regex(/^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/)
  .refine(s => s !== 'done' && s !== 'dropped', 'Reserved end')
const end = z.enum(['done', 'dropped'])
const target = z.union([id, z.array(id).min(2).max(30)])
const positive = z.int().positive()
const limits = z.strictObject({
  send_back: positive.default(3),
  parallel: positive.max(12).default(3),
  max_rounds: positive.optional(),
  max_minutes: positive.optional(),
})
const input = z.strictObject({
  placeholder: text.optional(),
  allow_attachments: z.boolean().optional(),
  required: z.boolean().optional(),
  choices: z.array(keyText).min(1).optional(),
})
const options = z.strictObject({
  review_of: z.array(id).min(1).optional(),
  model_hint: keyText.optional(),
  role: keyText.optional(),
  permission: z.enum(['read-only', 'ask', 'accept-edits', 'auto']).optional(),
  allowed_paths: z.array(z.string().refine(allowedPath, 'Invalid path'))
    .min(1).optional(),
})

export const BranchSchema = z.union([
  z.strictObject({ label: keyText, to: target, limit: positive.optional() }),
  z.strictObject({ label: keyText, end }),
])

const fields = {
  id, name: text, prompt: text, prefix: text.optional(),
  mode: z.enum(['auto', 'input', 'collab', 'review']).default('auto'),
  output: z.enum(['note', 'document']).default('note'),
  input: input.optional(), options: options.optional(),
}

export const StepSchema = z.union([
  z.strictObject({ ...fields, next: z.union([target, end]) }),
  z.strictObject({ ...fields, branches: z.array(BranchSchema).min(1) }),
])

const shape = z.strictObject({
  format: z.literal(2), name: text, description: text,
  short_name: text.optional(), when: text.optional(),
  limits: limits.default({ send_back: 3, parallel: 3 }),
  steps: z.array(StepSchema).min(1).max(30),
})

export type Branch = z.infer<typeof BranchSchema>
export type Step = z.infer<typeof StepSchema>
export type Definition = z.infer<typeof shape>
export type WorkflowInput = z.input<typeof shape>

export const WorkflowSchema = shape.transform((def, ctx) => {
  const checked = inspectGraph(def)
  if (checked.ok) return checked.graph
  for (const issue of checked.issues) ctx.addIssue({ code: 'custom', ...issue })
  return z.NEVER
})

export type Workflow = z.output<typeof WorkflowSchema>

function yamlSyntaxError(issue: YAMLError, lineCounter: LineCounter): SyntaxError {
  const offset = issue.pos?.[0]
  const loc = typeof offset === 'number' ? lineCounter.linePos(offset) : undefined
  const where = loc ? ` at line ${loc.line}, col ${loc.col}` : ''
  const code = issue.code ? ` [${issue.code}]` : ''
  return new SyntaxError(`Invalid YAML${code}${where}: ${issue.message}`, { cause: issue })
}

/** Decode a single YAML 1.2 workflow document and validate it against `WorkflowSchema`. */
export function parseWorkflowYaml(source: string): Workflow {
  let value: unknown
  try {
    const bytes = Buffer.byteLength(source, 'utf8')
    if (bytes > MAX_YAML_BYTES) {
      throw new SyntaxError(`Workflow YAML exceeds ${MAX_YAML_BYTES} byte limit (${bytes} bytes)`)
    }
    const lineCounter = new LineCounter()
    const doc = parseDocument(source, {
      version: '1.2',
      schema: 'core',
      strict: true,
      uniqueKeys: true,
      stringKeys: true,
      merge: false,
      prettyErrors: false,
      lineCounter,
    })
    const firstError = doc.errors[0]
    if (firstError) throw yamlSyntaxError(firstError, lineCounter)
    const firstWarning = doc.warnings[0]
    if (firstWarning) throw yamlSyntaxError(firstWarning, lineCounter)
    const yamlDirective = doc.directives?.yaml
    if (yamlDirective && yamlDirective.version !== '1.2') {
      throw new SyntaxError(`Unsupported YAML directive version ${yamlDirective.version}; expected 1.2`)
    }
    value = doc.toJS({ maxAliasCount: 0 })
  } catch (error) {
    if (error instanceof SyntaxError) throw error
    const message = error instanceof Error ? error.message : String(error)
    throw new SyntaxError(`Invalid YAML document: ${message}`, { cause: error })
  }
  return WorkflowSchema.parse(value)
}
