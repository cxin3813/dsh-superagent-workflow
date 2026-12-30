import { expect, it } from 'vitest'
import { z } from 'zod'
import { registerHttp } from '../src/app/http.ts'
import { PromptConflict } from '../src/app/prompts.ts'
import { SettingsConflict } from '../src/app/settings.ts'
import { WorkflowConflictError, WorkflowError } from '../src/executor/workflow/contracts.ts'
import type { HttpHost } from '../src/app/http.ts'
import { SettingsSchema } from '../src/policy.ts'
import { SetupError } from '../src/setup.ts'
import type { Detail } from '../src/app/workflow-library.ts'
import { startRuntime } from './fixtures/host.ts'
import { approvalOf, INPUT_DRAFT } from './fixtures/workflow.ts'

type Handler = (req: unknown, res: unknown) => Promise<void>
type Headers = Record<string, string | undefined>
/** Mount management HTTP routes on a fake web server and return a request helper that includes default panel headers. */
function serve(runtime: Partial<Record<keyof HttpHost, unknown>>, host = '127.0.0.1') {
  let handler: Handler = async () => {}
  const ctx = { webServer: { host, port: 3082, register: (route: { handler: Handler }) => { handler = route.handler; return () => {} } } }
  registerHttp(ctx as never, { ready: Promise.resolve(), ...runtime } as unknown as HttpHost)
  return async (method: string, path: string, body?: unknown, headers: Headers = {}) => {
    let status = 0, text = ''
    const chunks = body === undefined ? [] : [Buffer.from(typeof body === 'string' ? body : JSON.stringify(body))]
    const sent = Object.fromEntries(Object.entries({ host: '127.0.0.1:3082', 'x-orchestrator-request': '1', ...headers }).filter(([,
      value]) => value !== undefined))
    const req = { method, url: `/orchestrator/api/${path}`, headers: sent, async *[Symbol.asyncIterator]() { yield* chunks } }
    await handler(req, { writeHead: (code: number) => { status = code }, end: (data: string) => { text = data } })
    return { status, body: JSON.parse(text) as Record<string, unknown> }
  }
}

it('answers each kind of failure with its own status', async () => {
  const saves: unknown[] = []
  const call = serve({
    store: { tickets: { get: () => undefined }, blockRevision: () => 0 },
    sources: { instances: () => [{ id: 'github' }] },
    settings: { save: async (...args: unknown[]) => {
      saves.push(args)
      if (args[1] === 'stale') throw new SettingsConflict('Settings changed. Reload before saving.')
      if (args[1] === 'invalid') z.object({ maxWorkers: z.number() }).parse({})
      if (args[1] === 'refused') throw new SetupError('agentCliUnset')
      if (args[1] === 'broken') throw new Error('disk full')
      return { saved: true, revision: 1, restarting: false }
    } },
  })
  expect(await call('PUT', 'settings/executor', { value: 'stale', revision: 0 })).toMatchObject({ status: 409 })
  expect(await call('PUT', 'settings/executor', { value: 'invalid', revision: 0 })).toMatchObject({ status: 400, body: { issues: [{ path: 'maxWorkers' }] } })
  expect(await call('PUT', 'settings/source:github', { value: 'refused', revision: 0 })).toMatchObject({ status: 400, body: { setup: { code: 'agentCliUnset', place: 'github' } } })
  expect(await call('PUT', 'settings/executor', { value: 'broken', revision: 0 })).toEqual({ status: 500, body: { error: 'disk full' } })
  // Block names are validated before calling settings.save: reject unknown blocks or non-existent Sources.
  expect(await call('PUT', 'settings/pause', { value: {}, revision: 0 })).toMatchObject({ status: 400 })
  expect(await call('PUT', 'settings/source:feishu', { value: {}, revision: 0 })).toEqual({ status: 404, body: { error: 'Source not found' } })
  expect(saves).toHaveLength(4)
  expect(await call('POST', 'tickets/t9/retry')).toEqual({ status: 404, body: { error: 'Ticket not found' } })
  expect(await call('GET', 'nothing/here')).toEqual({ status: 404, body: { error: 'Unknown operation' } })
  expect(await call('POST', 'executor/pause', 'not json')).toEqual({ status: 400, body: { error: 'The request body is not JSON' } })
})

it('decodes path parameters and parses each route\'s query', async () => {
  const seen: unknown[] = []
  const call = serve({
    store: { settings: () => SettingsSchema.parse({}),
      read: { decisions: (filter: unknown, offset: number, limit: number) => { seen.push({ filter, offset, limit }); return { items: [], more: false } } } },
    links: () => () => ({ url: '', label: { zh: '', en: '' } }),
    engine: { unsubscribe: (key: string) => { seen.push(key); return true } },
    sessions: { delivery: async () => 'injected' },
  })
  expect(await call('POST', `threads/${encodeURIComponent('feishu:oc_1:om/root')}/unsubscribe`)).toMatchObject({ status: 200, body: { context_delivery: 'injected' } })
  // Invalid offsets default to 0, and limits above the route maximum are clamped.
  expect(await call('GET', 'decisions?kind=accept%2Creopen&limit=500&offset=x&window=24h')).toEqual({ status: 200, body: { items: [], next_offset: null } })
  expect(seen).toEqual(['feishu:oc_1:om/root', { filter: { kinds: ['accept', 'reopen'], since: expect.any(String) }, offset: 0, limit: 200 }])
})

it('answers only a same-origin request from the panel on the loopback address', async () => {
  const call = serve({ sessions: { delivery: async () => 'injected' }, engine: { unsubscribe: () => true } })
  const post = (headers: Headers) => call('POST', 'threads/github%3A1/unsubscribe', undefined, headers)
  for (const headers of [{ 'x-orchestrator-request': undefined }, { host: 'evil.example:3082' }, { host: '127.0.0.1:9999' },
    { origin: 'http://evil.example' }, { host: 'localhost:3082', origin: 'http://127.0.0.1:3082' }]) {
    expect(await post(headers), JSON.stringify(headers)).toEqual({ status: 403,
      body: { error: 'Same-origin management request required' } })
  }
  expect(await post({ host: 'localhost:3082', origin: 'http://localhost:3082' })).toMatchObject({ status: 200 })
  // Management routes require a loopback Web server.
  expect(() => serve({}, '0.0.0.0')).toThrow('Orchestrator management requires a loopback Web server')
})

it('answers a prompt save that lost a race with 409, and a settings body over 128 KiB with 400', async () => {
  const saves: unknown[] = []
  const call = serve({
    machine: { promptMaxChars: { get: () => 100_000 } },
    store: { atomic: (work: () => unknown) => work(), blockRevision: () => 0 },
    prompts: { save: () => { throw new PromptConflict('Prompt version changed to 3; compare the latest version before saving') } },
    sessions: { notify: () => {}, delivery: async () => 'injected' },
    settings: { save: async (...args: unknown[]) => { saves.push(args); return { saved: true, revision: 1, restarting: false } } },
  })
  expect(await call('PUT', 'prompts', { config: {}, baseRevision: 2 }))
    .toEqual({ status: 409, body: { error: 'Prompt version changed to 3; compare the latest version before saving' } })
  const value = { prepare: 'x'.repeat(128 * 1024) }
  expect(await call('PUT', 'settings/executor', { value, revision: 0 })).toEqual({ status: 400,
    body: { error: `Request exceeds ${128 * 1024} bytes` } })
  expect(saves).toEqual([])
})

it('maps GET/POST tickets/:id/workflow responses and WorkflowError/WorkflowConflictError statuses', async () => {
  const call = serve({
    workflow: {
      view: (id: string) => {
        if (id === 'missing') throw new WorkflowError(404, 'Workflow ticket not found')
        return {
          lastOutput: null,
          assignment_id: 'a1',
          workflow_id: 'wf1',
          phase: 'review',
          revision: 3,
          current: { step: 'review', round: 2, prompt: 'Review it', choices: [], required: true, outcomes: ['ok', 'rework'], back: ['rework'], output: { note: 'ready', outcome: 'ok' }, session_id: 'wf-1' },
          error: null,
        }
      },
      submitDecision: (id: string, body: unknown) => {
        if (id === 'missing') throw new WorkflowError(404, 'Workflow ticket not found')
        const action = (body as { action?: string })?.action
        if (action === 'bad') throw new WorkflowError(400, 'Invalid back branch')
        if (action === 'stale') throw new WorkflowConflictError('Revision conflict')
        return { accepted: true as const }
      },
    },
  })
  expect(await call('GET', 'tickets/t1/workflow')).toMatchObject({ status: 200, body: { workflow_id: 'wf1', phase: 'review', revision: 3 } })
  expect(await call('GET', 'tickets/missing/workflow')).toEqual({ status: 404, body: { error: 'Workflow ticket not found' } })
  expect(await call('POST', 'tickets/t1/workflow', { action: 'approve' })).toEqual({ status: 200, body: { accepted: true } })
  expect(await call('POST', 'tickets/t1/workflow', { action: 'bad' })).toEqual({ status: 400, body: { error: 'Invalid back branch' } })
  expect(await call('POST', 'tickets/t1/workflow', { action: 'stale' })).toEqual({ status: 409, body: { error: 'Revision conflict' } })
  expect(await call('POST', 'tickets/t1/workflow', { action: 'approve' }, { 'x-orchestrator-request': undefined })).toMatchObject({ status: 403 })
})

it('mounts every workflow route with same-origin checks, strict request shapes and exact version queries', async () => {
  const h = await startRuntime()
  try {
    const call = h.api
    const { body } = await call('GET', 'workflows')
    expect(body).toEqual({ items: [] })
    const { body: created, status } = await call('POST', 'workflows', { ...INPUT_DRAFT, id: 'A / % ß' })
    expect(status).toBe(200)
    const { workflow } = created as unknown as Detail
    const path = `workflows/${workflow.key}`
    for (const [method, url] of [
      ['GET', 'workflows'], ['GET', path], ['POST', 'workflows/validate'], ['POST', 'workflows'], ['PUT', path],
      ['POST', `${path}/approve`], ['POST', `${path}/revoke`], ['PUT', `${path}/source`], ['DELETE', path],
    ] as const) expect(await call(method, url, undefined, { origin: 'http://other.test' })).toMatchObject({ status: 403 })
    expect(await call('GET', path)).toMatchObject({ status: 200, body: { workflow: { id: 'A / % ß' } } })
    expect(await call('GET', `${path}?version=1`)).toMatchObject({ status: 200, body: { selected: { version: 1 } } })
    for (const version of ['', '0', '-1', '1.5', '1e2', '%20', 'a', '9007199254740992', '01']) {
      expect(await call('GET', `${path}?version=${version}`)).toMatchObject({
        status: 400, body: { code: 'invalidRequest', issues: [{ path: 'version' }] },
      })
    }
    expect(await call('GET', `${path}?version=2`)).toMatchObject({ status: 404, body: { code: 'workflowNotFound' } })
    for (const malformed of ['%', 'not-a-key']) {
      expect(await call('GET', `workflows/${malformed}`)).toMatchObject({ status: 400, body: { code: 'invalidRequest', issues: [{ path: 'key' }] } })
    }
    expect(await call('PUT', path, { ...INPUT_DRAFT, revision: '1' })).toMatchObject({
      status: 400, body: { code: 'invalidRequest', issues: [{ path: 'revision' }] },
    })
    expect(await call('POST', 'workflows/validate', { ...INPUT_DRAFT, approvedAt: 'fake' })).toMatchObject({
      status: 400, body: { code: 'invalidRequest', issues: [{ path: 'approvedAt' }] },
    })
    expect(await call('POST', 'workflows/validate', { ...INPUT_DRAFT, candidates: [{ ...INPUT_DRAFT.candidates[0], route: { provider: 'p' } }] }))
      .toMatchObject({ status: 400, body: { code: 'invalidRequest', issues: [{ path: 'candidates.0.route.model' }] } })
    expect(await call('POST', 'workflows/validate', { ...INPUT_DRAFT, yaml: INPUT_DRAFT.yaml + '#' + 'x'.repeat(130 * 1024) })).toMatchObject({ status: 200 })
    expect(await call('POST', 'workflows/validate', { ...INPUT_DRAFT, yaml: INPUT_DRAFT.yaml + '#' + '好'.repeat(90 * 1024) }))
      .toMatchObject({ status: 400, body: { code: 'invalidWorkflow', issues: [{ path: 'yaml' }] } })
    expect(await call('POST', 'workflows/validate', { ...INPUT_DRAFT, yaml: 'x'.repeat(2 * 1024 * 1024) }))
      .toMatchObject({ status: 400, body: { code: 'invalidRequest' } })
    expect(await call('PUT', `${path}/source`, { revision: 1, source: 'unknown' })).toMatchObject({ status: 404, body: { code: 'sourceNotFound' } })
    expect(await call('DELETE', path, { revision: 1 })).toEqual({ status: 200, body: { deleted: true } })
    expect(await call('GET', path)).toMatchObject({ status: 404, body: { code: 'workflowNotFound' } })
    const recreated = await call('POST', 'workflows', { ...INPUT_DRAFT, id: workflow.id })
    expect(recreated.body.workflow).not.toHaveProperty('key', workflow.key)
    expect(recreated.body.workflow).toMatchObject({ status: 'pending', revision: 1, source: null })
  } finally { await h.stop() }
})

it('serializes workflow writers under one optimistic lock and refuses a second claimant for a source', async () => {
  const h = await startRuntime()
  try {
    const create = async (id: string) => (await h.api('POST', 'workflows', { ...INPUT_DRAFT, id })).body as unknown as Detail
    const paths = (w: Detail['workflow']) => `workflows/${w.key}`
    const race = async (a: Promise<{status: number; body: Record<string, unknown>}>, b: typeof a, code = 'revisionConflict') => {
      const results = await Promise.all([a, b])
      expect(results.map(result => result.status).sort()).toEqual([200, 409])
      expect(results.find(result => result.status === 409)?.body).toMatchObject({ code })
      return results.find(result => result.status === 200)!.body as unknown as Detail
    }
    const { workflow: first } = await create('first')
    const path = paths(first)
    const one = await race(
      h.api('PUT', path, { ...INPUT_DRAFT, revision: 1, yaml: INPUT_DRAFT.yaml + '# one' }),
      h.api('PUT', path, { ...INPUT_DRAFT, revision: 1, yaml: INPUT_DRAFT.yaml + '# two' }),
    )
    expect(one.versions).toHaveLength(2)
    await race(
      h.api('POST', `${path}/approve`, approvalOf(one.workflow)),
      h.api('PUT', path, { ...INPUT_DRAFT, revision: 2, yaml: INPUT_DRAFT.yaml + '# three' }),
    )
    const head = (await h.api('GET', path)).body as unknown as Detail
    const approved = head.workflow.status === 'approved' ? head : (await h.api('POST', `${path}/approve`, approvalOf(head.workflow))).body as unknown as Detail
    const v1 = approved.versions.find(version => version.version === 1)!
    await race(
      h.api('POST', `${path}/revoke`, { version: approved.workflow.version, revision: approved.workflow.revision }),
      h.api('POST', `${path}/approve`, approvalOf({ ...approved.workflow, ...v1 })),
    )
    const latest = (await h.api('GET', path)).body as unknown as Detail
    const ready = latest.workflow.status === 'approved' ? latest : (await h.api('POST', `${path}/approve`, approvalOf(latest.workflow))).body as unknown as Detail
    const { workflow: second } = await create('second')
    const other = (await h.api('POST', `${paths(second)}/approve`, approvalOf(second))).body as unknown as Detail
    const bound = await race(
      h.api('PUT', `${path}/source`, { revision: ready.workflow.revision, source: 'feishu' }),
      h.api('PUT', `${paths(second)}/source`, { revision: other.workflow.revision, source: 'feishu' }),
      'sourceInUse',
    )
    expect(bound.workflow.source).toBe('feishu')
    expect((await h.api('GET', 'workflows')).body.items).toHaveLength(2)
    expect(h.runtime.store.db.prepare("SELECT id FROM workflow_library WHERE source = 'feishu'").all()).toEqual([{ id: bound.workflow.id }])
    expect(await h.api('DELETE', paths(bound.workflow), { revision: bound.workflow.revision }))
      .toMatchObject({ status: 409, body: { code: 'workflowInUse' } })
  } finally { await h.stop() }
})
