import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import type { Detail, Summary } from '../src/app/workflow-library.ts'
import { latestAssignment, type Trigger } from '../src/core/index.ts'
import { feishu, startRuntime, type Host } from './fixtures/host.ts'
import { approvalOf, INPUT_DRAFT } from './fixtures/workflow.ts'

const catalog = [{ ...INPUT_DRAFT, id: 'request-check', source: 'feishu' }]
const active: Host[] = [], directories: string[] = []
afterEach(async () => {
  while (active.length) await active.pop()!.stop()
  while (directories.length) rmSync(directories.pop()!, { recursive: true, force: true })
})
async function start(options?: Parameters<typeof startRuntime>[0]) {
  const host = await startRuntime(options)
  active.push(host)
  return host
}
const pathOf = (key: string) => `workflows/${key}`
const ticketPath = (id: string) => `tickets/${id}/workflow`
const details = (body: unknown) => body as Detail
async function listed(host: Host) {
  return (await host.api('GET', 'workflows')).body.items as Summary[]
}
const github: Trigger = {
  id: 'github:issue-17', source: 'github', threads: [{ source: 'github', id: '17' }],
  actor: { source: 'github', id: 'alice' }, human: true, addressed: 'mention', at: '2026-09-09T00:00:17.000Z',
  text: '@agent-bot fix the footer', channel: { source: 'github', thread: 'github:17', address: { number: '17' } },
  meta: { number: 17, kind: 'issue' },
}
const acceptItem = (trigger: Trigger) => ({
  trigger_id: trigger.id, kind: 'accept', title: 'Check changes', worktree_name: 'check-changes', acknowledgement: '收到，核对改动。',
})

it('rolls back an unapproved catalog accept per item, then admits exactly the approved snapshot', async () => {
  const h = await start({ workflows: catalog })
  const [pending] = await listed(h)
  expect(pending).toMatchObject({ id: 'request-check', origin: 'catalog', source: 'feishu', status: 'pending' })
  const { store } = h.runtime
  const request = feishu('1', '@bot 审查配置')
  h.runtime.receive(request)
  h.runtime.receive(github)
  await h.runtime.idle()
  const disposition = store.triggers.disposition(request.id)
  const { results } = await h.runTool(h.runtime.masterId, 'orchestrator_route', {
    decisions: [acceptItem(request), acceptItem(github)],
  }) as { results: { refused?: string; ticket?: { ticket_id: string } }[] }
  expect(results[0]?.refused).toMatch(/request-check.*v1.*not approved/)
  expect(results[0]?.refused).not.toContain('retry this item')
  const ordinaryId = results[1]?.ticket?.ticket_id
  expect(ordinaryId).toBeTruthy()
  expect(store.tickets.list().map(ticket => ticket.id)).toEqual([ordinaryId])
  expect(store.triggers.disposition(request.id)).toEqual(disposition)
  expect(store.db.prepare('SELECT * FROM workflow_bindings').all()).toEqual([])
  expect(store.db.prepare('SELECT * FROM workflow_ticket_proofs').all()).toEqual([])
  expect(store.db.prepare('SELECT * FROM workflow_runs').all()).toEqual([])
  await vi.waitFor(() => expect(h.agents.has(`worker-${ordinaryId}`)).toBe(true))

  const approval = await h.api('POST', `${pathOf(pending!.key)}/approve`, approvalOf(pending!))
  expect(approval.status).toBe(200)
  const accepted = await h.route(acceptItem(request))
  const ticketId = (accepted.ticket as { ticket_id: string }).ticket_id
  const ticket = store.tickets.get(ticketId)!
  expect(await h.api('GET', ticketPath(ticketId))).toMatchObject({ status: 200, body: { phase: 'input', workflow_id: 'request-check' } })
  expect(store.workflows.verifiedSnapshot(ticketId)?.proof).toEqual({
    key: pending!.key, version: 1, sha256: pending!.sha256, specSha256: pending!.specSha256,
  })
  expect(latestAssignment(ticket)?.id).toBeTruthy()
  expect(h.agents.has(`worker-${ticketId}`)).toBe(false)
})

it('binds a panel-created approval, pins existing tickets to v1, and keeps new accepts blocked until v2 approval', async () => {
  const h = await start()
  const created = await h.api('POST', 'workflows', { id: 'panel-created', ...INPUT_DRAFT })
  const row = details(created.body).workflow
  const path = pathOf(row.key)
  expect(await h.api('PUT', `${path}/source`, { revision: 1, source: 'feishu' })).toMatchObject({ status: 409, body: { code: 'notApproved' } })
  expect((await h.api('POST', `${path}/approve`, approvalOf(row))).status).toBe(200)
  expect(await h.api('PUT', `${path}/source`, { revision: 2, source: 'feishu' })).toMatchObject({ status: 200 })
  const { ticket } = await h.acceptedTicket(feishu('1', '@bot 第一个任务'))
  const makeV2 = await h.api('PUT', path, { ...INPUT_DRAFT, yaml: INPUT_DRAFT.yaml + '# V2', revision: 3 })
  const v2 = details(makeV2.body).workflow
  expect(v2).toMatchObject({ status: 'pending', version: 2, revision: 4, source: 'feishu' })
  const second = feishu('2', '@bot 第二个任务')
  h.runtime.receive(second)
  await h.runtime.idle()
  await expect(h.route(acceptItem(second))).rejects.toThrow(/v2.*not approved/)
  expect(h.runtime.store.tickets.list()).toHaveLength(1)
  expect(() => h.runtime.workflow.assertStartable(ticket.id)).not.toThrow()
  expect(await h.api('POST', `${path}/approve`, approvalOf(v2))).toMatchObject({ status: 200 })

  // Invalid stored YAML or either detached policy/content digest must fail before a new ticket can be written.
  const { db } = h.runtime.store
  for (const sql of [
    "UPDATE workflow_versions SET cap = 'accept-edits' WHERE key = ? AND version = 2",
    "UPDATE workflow_versions SET cap = 'read-only', yaml = yaml || '# drift' WHERE key = ? AND version = 2",
  ]) {
    db.prepare(sql).run(row.key)
    await expect(h.route(acceptItem(second))).rejects.toThrow(/v2.*hash mismatch/)
  }
  db.prepare('UPDATE workflow_versions SET yaml = ? WHERE key = ? AND version = 2').run(INPUT_DRAFT.yaml + '# V2', row.key)
  expect(await h.route(acceptItem(second))).toHaveProperty('ticket')
  const bound = (await listed(h))[0]!
  expect(await h.api('PUT', `${path}/source`, { revision: bound.revision, source: null })).toMatchObject({ status: 200 })
  expect(await h.api('DELETE', path, { revision: bound.revision + 1 })).toMatchObject({ status: 409, body: { code: 'workflowInUse' } })
})

it('preflights both retry entrypoints without modifying a ticket, then permits explicit retry of the reapproved version', async () => {
  const h = await start({ workflows: catalog, approveCatalog: true })
  const [approved] = await listed(h)
  const path = pathOf(approved!.key)
  const { ticket } = await h.acceptedTicket(feishu('1', '@bot 测试重试门禁'))
  const { store, engine } = h.runtime, { db } = store
  const { id } = ticket
  const basePlan = db.prepare('SELECT plan FROM workflow_bindings WHERE ticket_id = ?').get(id)!.plan as string
  const snapshot = () => store.tickets.get(id)!
  const run = vi.spyOn(engine, 'retryTicket')
  const retryPath = `tickets/${id}/retry`
  async function rejects(code: string, reason: RegExp) {
    const before = snapshot()
    expect(await h.api('POST', retryPath)).toMatchObject({ status: 409, body: { code, error: expect.stringMatching(reason) } })
    expect(await h.runTool(h.runtime.masterId, 'orchestrator_ticket_retry', { ticket_id: id })).toEqual({ refused: expect.stringMatching(reason) })
    expect(run).not.toHaveBeenCalled()
    expect(snapshot()).toEqual(before)
  }

  const revoke = await h.api('POST', `${path}/revoke`, { revision: approved!.revision, version: 1 })
  expect(revoke.status).toBe(200)
  expect((await h.api('GET', ticketPath(id))).body).toMatchObject({ phase: 'blocked', error: expect.stringContaining('revoked') })
  // Submitting the prior human decision is refused after the runtime closes the run.
  expect((await h.api('POST', ticketPath(id), { assignment_id: latestAssignment(ticket)!.id, revision: 0, step: 'ask', round: 1, action: 'input', value: 'go' })).status).toBe(409)
  await rejects('notApproved', /revoked/)
  const { workflow } = details(revoke.body)
  expect((await h.api('POST', `${path}/approve`, approvalOf(workflow))).status).toBe(200)
  expect(snapshot().assignments).toHaveLength(1) // Approval never replays the old assignment.

  db.prepare("UPDATE workflow_versions SET yaml = yaml || '# drift' WHERE key = ? AND version = 1").run(workflow.key)
  await rejects('hashMismatch', /content or approval hash mismatch/)
  db.prepare('UPDATE workflow_versions SET yaml = ? WHERE key = ? AND version = 1').run(INPUT_DRAFT.yaml, workflow.key)
  db.prepare("UPDATE workflow_versions SET cap = 'accept-edits' WHERE key = ? AND version = 1").run(workflow.key)
  await rejects('hashMismatch', /content or approval hash mismatch/)
  db.prepare("UPDATE workflow_versions SET cap = 'read-only' WHERE key = ? AND version = 1").run(workflow.key)

  db.prepare("UPDATE workflow_bindings SET plan = json_set(plan, '$.definition.steps[0].prompt', 'Tampered prompt') WHERE ticket_id = ?").run(id)
  await rejects('hashMismatch', /plan snapshot hash mismatch/)
  db.prepare('UPDATE workflow_bindings SET plan = ? WHERE ticket_id = ?').run(basePlan, id)
  db.prepare("UPDATE workflow_ticket_proofs SET sha256 = 'bad' WHERE ticket_id = ?").run(id)
  await rejects('hashMismatch', /snapshot approval hashes/)
  db.prepare('UPDATE workflow_ticket_proofs SET sha256 = ? WHERE ticket_id = ?').run(workflow.sha256, id)

  const proof = db.prepare('SELECT * FROM workflow_ticket_proofs WHERE ticket_id = ?').get(id)!
  db.prepare('DELETE FROM workflow_ticket_proofs WHERE ticket_id = ?').run(id)
  await rejects('corruptSnapshot', /missing or invalid approval proof/)
  db.prepare('INSERT INTO workflow_ticket_proofs VALUES (?,?,?,?,?,?,?)').run(
    proof.ticket_id!, proof.kind!, proof.plan_sha256!, proof.key!, proof.version!, proof.sha256!, proof.spec_sha256!,
  )
  expect(await h.api('POST', retryPath)).toEqual({ status: 200, body: { retried: true } })
  expect(run).toHaveBeenCalledExactlyOnceWith(id)
  expect(snapshot().assignments).toHaveLength(2)
  expect(latestAssignment(snapshot())?.id).not.toBe(latestAssignment(ticket)?.id)
})

it('persists an absent catalog decision and ignores files created after first Runtime startup', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'wf-absent-'))
  directories.push(directory)
  const first = await startRuntime({ directory, keepDirectory: true })
  try {
    expect(first.runtime.store.db.prepare('SELECT result FROM workflow_catalog_import').get()).toEqual({ result: 'absent' })
  } finally { await first.stop() }
  const reopened = await start({ directory, keepDirectory: true, workflows: catalog })
  expect(await listed(reopened)).toEqual([])
  const { ticket, sessionId } = await reopened.acceptedTicket(feishu('1', '@bot 普通工单'))
  expect(reopened.runtime.store.workflows.isBound(ticket.id)).toBe(false)
  expect(reopened.agents.has(sessionId)).toBe(true)
})

it('revokes queued and resolving model turns before they create a Session or send a prompt', async () => {
  const entered = Promise.withResolvers<void>(), resume = Promise.withResolvers<void>()
  const yaml = INPUT_DRAFT.yaml.replace('mode: input', 'mode: auto')
  const h = await start({
    workflows: [{ ...catalog[0], yaml }], approveCatalog: true,
    resolveModel: async value => {
      if ((value as { provider?: string }).provider === 'p') { entered.resolve(); await resume.promise }
      return value
    },
  })
  const { runtime } = h
  const [row] = await listed(h)
  const first = feishu('1', '@bot 准备模型')
  const second = feishu('2', '@bot 排队等待')
  try {
    h.runtime.receive(first)
    await h.runtime.idle()
    const one = await h.route(acceptItem(first))
    const id1 = (one.ticket as { ticket_id: string }).ticket_id
    await entered.promise
    h.runtime.receive(second)
    await h.runtime.settings.pause(true, 'panel')
    const two = await h.route(acceptItem(second))
    const id2 = (two.ticket as { ticket_id: string }).ticket_id
    expect((await h.api('GET', ticketPath(id2))).body).toMatchObject({ phase: 'queued' })

    expect(await h.api('POST', `${pathOf(row!.key)}/revoke`, { version: 1, revision: row!.revision })).toMatchObject({ status: 200 })
    resume.resolve()
    await runtime.idle()
    for (const id of [id1, id2]) {
      expect((await h.api('GET', ticketPath(id))).body).toMatchObject({ phase: 'blocked', error: expect.stringContaining('revoked') })
    }
    expect([...h.agents.keys()].filter(id => id.startsWith('wf-') || id.startsWith('worker-'))).toEqual([])
    expect(h.deliveries.mock.calls.filter(([call]) => call.sessionId.startsWith('wf-'))).toEqual([])
    expect(runtime.workflow.slotIds()).toEqual([])
    expect(runtime.effects.pending('launch')).toBe(false)
  } finally { resume.resolve() }
})

it('guards model tools and refuses a follow-up steer or new report after live integrity drift', async () => {
  const yaml = INPUT_DRAFT.yaml.replace('mode: input', 'mode: auto')
  const h = await start({ workflows: [{ ...catalog[0], yaml }], approveCatalog: true, parentTools: ['read', 'write'] })
  const [row] = await listed(h)
  const { ticket } = await h.acceptedTicket(feishu('1', '@bot 执行步骤'))
  const started = await h.api('GET', ticketPath(ticket.id))
  const session = (started.body.current as { session_id: string }).session_id
  expect(session).toMatch(/^wf-/)
  expect(h.checkGuard(session, 'read')).toBeUndefined()
  h.runtime.store.db.prepare("UPDATE workflow_versions SET yaml = yaml || '# drift' WHERE key = ?").run(row!.key)
  expect(h.checkGuard(session, 'read')).toMatch(/hash mismatch/)
  const followup = feishu('2', '还有问题', { root_id: 'om_1', mentions: [] })
  expect(h.runtime.receive(followup)).toBe('stored')
  expect(await h.runTool(session, 'report_step', { note: 'late' })).toMatchObject({ accepted: false })
  await h.runtime.idle()
  expect((await h.api('GET', ticketPath(ticket.id))).body).toMatchObject({ phase: 'blocked', error: expect.stringContaining('hash mismatch') })
  expect(h.relays(session)).not.toContainEqual(expect.objectContaining({ trigger_id: followup.id }))
  expect(h.runtime.store.tickets.get(ticket.id)?.inputs).toContainEqual(expect.objectContaining({ triggerId: followup.id }))
  expect(h.runtime.workflow.slotIds()).toEqual([])
})
