/**
 * End-to-end Phase 3 integration tests with real Runtime, SQLite schema 13, real Git worktrees,
 * parallel fan-out/join, shared WorkerSlots fairness, permission narrowing, sibling cancellation,
 * publication crash-window recovery, and orphan lane cleanup.
 */
import { execFileSync } from 'node:child_process'
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Store } from '../src/app/store.ts'
import { WorkflowLibrary, type Summary } from '../src/app/workflow-library.ts'
import { latestAssignment } from '../src/core/index.ts'
import { batchRefPrefix, laneDirectory, laneRootDirectory, recoveryRefName, targetRefName } from '../src/executor/workflow/git-lanes.ts'
import { deferred } from './fixtures/async.ts'
import { feishu, startRuntime, type Host } from './fixtures/host.ts'
import { gitEnv } from './fixtures/git.ts'
import { approvalOf } from './fixtures/workflow.ts'

const hosts: Host[] = []
const tempDirs: string[] = []
function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  tempDirs.push(dir)
  return dir
}
afterEach(async () => {
  while (hosts.length) await hosts.pop()!.stop()
  while (tempDirs.length) rmSync(tempDirs.pop()!, { recursive: true, force: true })
  vi.restoreAllMocks()
})

function git(cwd: string, ...args: string[]): string {
  return execFileSync('git', [
    '-c', 'user.name=Test User',
    '-c', 'user.email=test@example.com',
    '-c', 'commit.gpgSign=false',
    '-c', 'core.hooksPath=/dev/null',
    ...args,
  ], {
    cwd,
    env: gitEnv({ GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1' }),
    encoding: 'utf8',
  }).trim()
}

function writeRel(root: string, rel: string, content: string): void {
  const full = join(root, rel)
  mkdirSync(dirname(full), { recursive: true })
  writeFileSync(full, content, 'utf8')
}

/** Capture a consistent point-in-time SQLite snapshot of a live Runtime (simulating hard kill without graceful shutdown). */
function snapshotLiveDb(h: Host, tag: string): string {
  const snapDir = tempDir(`db-snap-${tag}-`)
  const snapPath = join(snapDir, 'snapshot.sqlite')
  h.runtime.store.db.exec(`VACUUM INTO '${snapPath.replaceAll("'", "''")}'`)
  return snapPath
}

/** Replace `stateDir/orchestrator.sqlite` (dropping WAL/SHM) with a previously captured live crash snapshot. */
function restoreCrashDb(stateDir: string, snapPath: string): void {
  const target = join(stateDir, 'orchestrator.sqlite')
  rmSync(`${target}-wal`, { force: true })
  rmSync(`${target}-shm`, { force: true })
  copyFileSync(snapPath, target)
}

/** Verify no lane worktrees, admin entries under `.git/worktrees`, or temporary workflow refs remain for `batchId`. */
function assertBatchGitClean(originRepo: string, stateDir: string, batchId: string, unrelatedWt: string): void {
  expect(existsSync(laneRootDirectory(stateDir, batchId))).toBe(false)
  const porcelain = git(originRepo, 'worktree', 'list', '--porcelain')
  expect(porcelain).not.toContain(batchId)
  expect(porcelain).toContain(realpathSync(unrelatedWt))
  const adminRoot = join(originRepo, '.git', 'worktrees')
  if (existsSync(adminRoot)) {
    for (const entry of readdirSync(adminRoot)) {
      const gitdirFile = join(adminRoot, entry, 'gitdir')
      if (existsSync(gitdirFile)) {
        expect(readFileSync(gitdirFile, 'utf8')).not.toContain(batchId)
      }
    }
  }
  expect(git(originRepo, 'for-each-ref', batchRefPrefix(batchId).slice(0, -1))).toBe('')
}

/** Create a bare-free origin repo + unrelated sibling worktree + a `prepare` shell command that adds a ticket linked worktree. */
function makeGitPrepareFixture() {
  const base = tempDir('wf-parallel-git-')
  const originRepo = join(base, 'origin')
  const unrelatedWt = join(base, 'unrelated')
  mkdirSync(originRepo, { recursive: true })
  git(originRepo, 'init', '-b', 'main')
  writeRel(originRepo, 'README.md', 'root\n')
  writeRel(originRepo, 'src/shared.ts', 'export const line = 0\n')
  git(originRepo, 'add', '-A')
  git(originRepo, 'commit', '-m', 'init')
  git(originRepo, 'worktree', 'add', '-b', 'keep/unrelated', unrelatedWt, 'main')
  const initHead = git(originRepo, 'rev-parse', 'HEAD')
  // Shell prepare command executed by DshExecutor.prepareDirectory using ticket env variables.
  const prepareCmd = `git -C ${JSON.stringify(originRepo)} worktree add -b "ticket/$DSH_SUPERAGENT_NAME" "$DSH_SUPERAGENT_DIR" main`
  return { base, originRepo, unrelatedWt, initHead, prepareCmd }
}

const THREE_WAY_YAML = `format: 2
name: 三路并行流
description: 入口写入后三路分叉合流
limits:
  parallel: 3
  send_back: 2
steps:
  - id: entry
    name: 准备
    mode: auto
    output: note
    prompt: 初始化目录
    options:
      permission: accept-edits
    next: [c, a, b]
  - id: a
    name: 分支A
    mode: auto
    output: note
    prompt: 编辑 src/a
    options:
      permission: accept-edits
      allowed_paths: ["src/a/**"]
    next: join
  - id: b
    name: 分支B
    mode: auto
    output: note
    prompt: 编辑 src/b
    options:
      permission: accept-edits
      allowed_paths: ["src/b/**"]
    next: join
  - id: c
    name: 分支C
    mode: auto
    output: note
    prompt: 编辑 src/c
    options:
      permission: accept-edits
      allowed_paths: ["src/c/**"]
    next: join
  - id: join
    name: 汇总
    mode: auto
    output: document
    prompt: 读取全部产出并汇总
    options:
      permission: read-only
    next: done
`

const DUAL_CONFLICT_YAML = `format: 2
name: 双路并行流
description: 双路可写并行
limits:
  parallel: 2
steps:
  - id: start
    name: 入口
    mode: input
    output: note
    prompt: 确认开始
    next: [left, right]
  - id: left
    name: 左路
    mode: auto
    output: note
    prompt: 编辑左路
    options:
      permission: accept-edits
    next: join
  - id: right
    name: 右路
    mode: auto
    output: note
    prompt: 编辑右路
    options:
      permission: accept-edits
    next: join
  - id: join
    name: 汇总
    mode: auto
    output: note
    prompt: 汇总
    options:
      permission: read-only
    next: done
`

const wait = <T>(fn: () => T | Promise<T>) => vi.waitFor(fn, { timeout: 10_000 })

function viewBatch(body: Record<string, unknown>) {
  return body.batch as { step: string; round: number; phase: string; session_id: string | null }[]
}

describe('R2/R3: Parallel Git lanes, declaration-order commit chain, read-only parallel, and send-back isolation', () => {
  it('runs entry write -> 3-way parallel in isolated lanes, merges in declaration order despite reverse submission, and delivers all outputs to join once', async () => {
    const fx = makeGitPrepareFixture()
    const h = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{
        id: 'three-way',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm1' }, hints: [] }],
        yaml: THREE_WAY_YAML,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 执行三路并行'))
    const ticketDir = ticket.execution!.directory

    // Step 1: entry writes `src/entry.ts` in its own single lane and submits -> published to ticket checkout before fan-out!
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(viewBatch(v.body)[0]?.phase).toBe('executing')
    })
    const vEntry = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const entrySid = viewBatch(vEntry.body)[0]!.session_id!
    const entryCwd = h.sessionCwds.get(entrySid)!
    expect(realpathSync(entryCwd)).not.toBe(realpathSync(ticketDir))
    writeRel(entryCwd, 'src/entry.ts', 'export const entry = true\n')
    expect(await h.runTool(entrySid, 'report_step', { note: 'entry done' })).toEqual({ accepted: true })
    h.idleAgent(entrySid)

    // Wait for fan-out batch [a#2, b#3, c#4]: with maxWorkers=2, only a#2 and b#3 start executing; c#4 stays queued!
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      const b = viewBatch(v.body)
      expect(b.map(t => `${t.step}#${t.round}`)).toEqual(['a#2', 'b#3', 'c#4'])
      expect(b[0]!.phase).toBe('executing')
      expect(b[1]!.phase).toBe('executing')
      expect(b[2]!.phase).toBe('queued')
    })
    expect(h.runtime.executor.activeCount()).toBe(2)

    // Entry's commit is already visible on ticket checkout and inside both lane A and lane B!
    const headBeforeFan = git(ticketDir, 'rev-parse', 'HEAD')
    expect(headBeforeFan).not.toBe(fx.initHead)
    expect(readFileSync(join(ticketDir, 'src/entry.ts'), 'utf8')).toBe('export const entry = true\n')

    const vFan1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const sidA = viewBatch(vFan1.body)[0]!.session_id!
    const sidB = viewBatch(vFan1.body)[1]!.session_id!
    const cwdA = h.sessionCwds.get(sidA)!
    const cwdB = h.sessionCwds.get(sidB)!
    expect(realpathSync(cwdA)).not.toBe(realpathSync(cwdB))
    expect(readFileSync(join(cwdA, 'src/entry.ts'), 'utf8')).toBe('export const entry = true\n')
    expect(readFileSync(join(cwdB, 'src/entry.ts'), 'utf8')).toBe('export const entry = true\n')

    // Write isolated files; B finishes FIRST -> releases its slot so C starts!
    writeRel(cwdA, 'src/a/one.ts', 'export const a = 1\n')
    writeRel(cwdB, 'src/b/two.ts', 'export const b = 2\n')
    expect(existsSync(join(cwdA, 'src/b/two.ts'))).toBe(false)
    expect(existsSync(join(cwdB, 'src/a/one.ts'))).toBe(false)

    expect(await h.runTool(sidB, 'report_step', { note: 'B done' })).toEqual({ accepted: true })
    h.idleAgent(sidB)

    // B settled -> ticket checkout STILL at headBeforeFan, and C now gets the freed slot!
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      const b = viewBatch(v.body)
      expect(b[1]!.phase).toBe('ready')
      expect(b[2]!.phase).toBe('executing')
    })
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(headBeforeFan)

    const vFan2 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const sidC = viewBatch(vFan2.body)[2]!.session_id!
    const cwdC = h.sessionCwds.get(sidC)!
    expect(existsSync(join(cwdC, 'src/b/two.ts'))).toBe(false) // C started from same B0!
    writeRel(cwdC, 'src/c/three.ts', 'export const c = 3\n')

    // Submit C before A (reverse order: B, C, A)
    expect(await h.runTool(sidC, 'report_step', { note: 'C done' })).toEqual({ accepted: true })
    h.idleAgent(sidC)
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(viewBatch(v.body)[2]!.phase).toBe('ready')
    })
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(headBeforeFan)

    // Now submit A (last of the batch) -> triggers integration in declaration order [a, b, c] and starts join#5!
    expect(await h.runTool(sidA, 'report_step', { note: 'A done' })).toEqual({ accepted: true })
    h.idleAgent(sidA)

    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      const b = viewBatch(v.body)
      expect(b).toHaveLength(1)
      expect(b[0]!.step).toBe('join')
      expect(b[0]!.round).toBe(5)
      expect(b[0]!.phase).toBe('executing')
    })

    // Verify commit chain on ticket checkout is strictly B0 -> a -> b -> c (3 commits in declaration order)!
    const headAfterFan = git(ticketDir, 'rev-parse', 'HEAD')
    const msgs = git(ticketDir, 'log', '--reverse', '--format=%s', `${headBeforeFan}..${headAfterFan}`).split('\n')
    expect(msgs).toHaveLength(3)
    expect(msgs[0]).toContain('step a round 2')
    expect(msgs[1]).toContain('step b round 3')
    expect(msgs[2]).toContain('step c round 4')
    expect(readFileSync(join(ticketDir, 'src/a/one.ts'), 'utf8')).toBe('export const a = 1\n')
    expect(readFileSync(join(ticketDir, 'src/b/two.ts'), 'utf8')).toBe('export const b = 2\n')
    expect(readFileSync(join(ticketDir, 'src/c/three.ts'), 'utf8')).toBe('export const c = 3\n')

    // Join received all 3 completed outputs in its prompt
    const vJoin = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const sidJoin = viewBatch(vJoin.body)[0]!.session_id!
    const joinPrompt = h.relays(sidJoin)[0]!
    expect((joinPrompt.completed_outputs as { step: string }[]).map(x => x.step)).toEqual(['entry', 'a', 'b', 'c'])

    // Complete join -> ticket ready & ended, all lane dirs cleaned up, unrelated worktree intact!
    expect(await h.runTool(sidJoin, 'report_step', { document: '# All merged' })).toEqual({ accepted: true })
    h.idleAgent(sidJoin)
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('done')
    })
    await wait(() => {
      expect(h.runtime.store.workflows.pendingCleanup()).toEqual([])
      expect(h.runtime.executor.activeCount()).toBe(0)
    })
    const assignId = latestAssignment(h.runtime.store.tickets.get(ticket.id)!)!.id
    for (const batch of h.runtime.store.workflows.batches(assignId)) {
      if (batch.checkpoint.git.kind !== 'none') {
        assertBatchGitClean(fx.originRepo, h.directory, batch.id, fx.unrelatedWt)
      }
    }
    expect(existsSync(fx.unrelatedWt)).toBe(true)
  }, 30_000)

  it('runs a pure read-only parallel batch after input without Git and prepares workspace directory only once', async () => {
    const readOnlyParYaml = `format: 2
name: 纯只读并行
description: 无 Git 纯只读并行
limits:
  parallel: 2
steps:
  - id: ask
    name: 确认
    mode: input
    output: note
    prompt: 输入目标
    next: [r1, r2]
  - id: r1
    name: 读A
    mode: auto
    output: note
    prompt: 读A
    options: { permission: read-only }
    next: done
  - id: r2
    name: 读B
    mode: auto
    output: note
    prompt: 读B
    options: { permission: read-only }
    next: done
`
    let prepareCalls = 0
    const h = await startRuntime({
      approveCatalog: true, workflows: [{
        id: 'ro-par',
        source: 'feishu',
        cap: 'read-only',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: readOnlyParYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: 'mkdir -p "$DSH_SUPERAGENT_DIR"' } })
      },
    })
    hosts.push(h)
    const origPrepare = h.runtime.executor.prepareDirectory.bind(h.runtime.executor)
    vi.spyOn(h.runtime.executor, 'prepareDirectory').mockImplementation(async (ticket, sig) => {
      prepareCalls++
      await origPrepare(ticket, sig)
    })

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 跑只读并行'))
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('input')
    })
    expect(prepareCalls).toBe(0) // input never prepares workspace!
    const vInput = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const res = await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: vInput.body.assignment_id,
      step: 'ask',
      round: 1,
      revision: vInput.body.revision,
      action: 'input',
      value: 'go',
    })
    expect(res.status).toBe(200)

    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      const b = viewBatch(v.body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    // First turn ran prepareDirectory exclusively before admitting sibling -> called exactly once!
    expect(prepareCalls).toBe(1)

    const vExec = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const [t1, t2] = viewBatch(vExec.body)
    expect(await h.runTool(t1!.session_id!, 'report_step', { note: 'read 1' })).toEqual({ accepted: true })
    h.idleAgent(t1!.session_id!)
    expect(await h.runTool(t2!.session_id!, 'report_step', { note: 'read 2' })).toEqual({ accepted: true })
    h.idleAgent(t2!.session_id!)

    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('done')
    })
  })
})

describe('G1/G3/S2/H1: Violations, conflicts, immediate drop, permission narrowing, mixed human batch, and retry after inspect', () => {
  it('blocks on merge conflict without modifying ticket checkout and never starts join', async () => {
    const fx = makeGitPrepareFixture()
    const h = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{
        id: 'dual-conflict',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: DUAL_CONFLICT_YAML,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 测冲突'))
    await wait(async () => {
      expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input')
    })
    const v0 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: v0.body.assignment_id, step: 'start', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const v1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const [left, right] = viewBatch(v1.body)
    writeRel(h.sessionCwds.get(left!.session_id!)!, 'src/shared.ts', 'export const line = 1\n')
    writeRel(h.sessionCwds.get(right!.session_id!)!, 'src/shared.ts', 'export const line = 2\n')

    expect(await h.runTool(left!.session_id!, 'report_step', { note: 'left' })).toEqual({ accepted: true })
    h.idleAgent(left!.session_id!)
    expect(await h.runTool(right!.session_id!, 'report_step', { note: 'right' })).toEqual({ accepted: true })
    h.idleAgent(right!.session_id!)

    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('blocked')
      expect(String(v.body.error)).toContain('Merge conflict')
      expect(String(v.body.error)).toContain('src/shared.ts')
    })
    // Ticket checkout still untouched at initHead, and all Git worktree / ref resources are cleaned!
    const ticketDir = ticket.execution!.directory
    const conflictAssign = latestAssignment(h.runtime.store.tickets.get(ticket.id)!)!.id
    const conflictBatch = h.runtime.store.workflows.batches(conflictAssign).find(b => b.firstRound === 2)!
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(fx.initHead)
    expect(readFileSync(join(ticketDir, 'src/shared.ts'), 'utf8')).toBe('export const line = 0\n')
    await wait(() => expect(h.runtime.store.workflows.pendingCleanup()).toEqual([]))
    assertBatchGitClean(fx.originRepo, h.directory, conflictBatch.id, fx.unrelatedWt)
  }, 30_000)

  it('freezes & cancels siblings on dropped even while sibling is mid-launch (B1), enforces allowed_paths rejection with full cleanup, and handles agent/error, manual stop, and deadline expiry (S2)', async () => {
    const dropYaml = `format: 2
name: 取消与权限流
description: 测试 dropped、B1 兄弟启动中止、allowed_paths 越界、agent/error、stop 与超时
limits:
  parallel: 2
steps:
  - id: entry
    name: 入口
    mode: input
    output: note
    prompt: 开始
    next: [w1, w2]
  - id: w1
    name: 支1
    mode: auto
    output: note
    prompt: 支1
    options:
      permission: accept-edits
      allowed_paths: ["src/a/**"]
    branches:
      - label: ok
        end: done
      - label: drop
        end: dropped
  - id: w2
    name: 支2
    mode: auto
    output: note
    prompt: 支2
    options:
      permission: accept-edits
      allowed_paths: ["src/b/**"]
    next: done
`
    // --- Sub-case 1 (B1): w1 reports `drop` WHILE sibling w2 is still inside resolveCallConfig / launch! ---
    const fx1 = makeGitPrepareFixture()
    const w2ResolveGate = deferred()
    let resolveCount = 0
    const h1 = await startRuntime({
      realGit: true,
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep', 'bash'],
      resolveModel: async (value: unknown) => {
        resolveCount++
        if (resolveCount === 2) await w2ResolveGate.promise
        return value
      },
      permissionPresets: {
        defaultPreset: 'danger-full-access',
        presets: {
          'read-only': { sandbox: 'read-only', approval: 'ask' },
          'workspace-write': { sandbox: 'workspace-write', approval: 'ask' },
          'danger-full-access': { sandbox: 'danger-full-access', approval: 'never' },
        },
      },
      approveCatalog: true, workflows: [{
        id: 'drop-wf',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: dropYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx1.prepareCmd } })
      },
    })
    hosts.push(h1)

    const { ticket: t1 } = await h1.acceptedTicket(feishu('1', '@bot 测 B1 dropped 中止启动中兄弟'))
    await wait(async () => expect((await h1.api('GET', `tickets/${t1.id}/workflow`)).body.phase).toBe('input'))
    const v0 = await h1.api('GET', `tickets/${t1.id}/workflow`)
    await h1.api('POST', `tickets/${t1.id}/workflow`, {
      assignment_id: v0.body.assignment_id, step: 'entry', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
    })
    // Wait for w1 executing while w2 is stuck in `starting` (inside resolveCallConfig)!
    await wait(async () => {
      const b = viewBatch((await h1.api('GET', `tickets/${t1.id}/workflow`)).body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'starting'])
    })
    const [w1] = viewBatch((await h1.api('GET', `tickets/${t1.id}/workflow`)).body)
    expect(h1.presetState.get(w1!.session_id!)).toBe('workspace-write')
    const assign1 = String(v0.body.assignment_id)
    const batch1 = h1.runtime.store.workflows.activeBatch(assign1)!

    // w1 reports `drop` -> aborts w2's launch signal; unblock w2's resolveCallConfig so it throws aborted!
    expect(await h1.runTool(w1!.session_id!, 'report_step', { outcome: 'drop', note: 'drop now' })).toEqual({ accepted: true })
    w2ResolveGate.resolve()
    h1.idleAgent(w1!.session_id!)

    // B1 invariant: run MUST settle to `dropped`, NEVER overwritten to `failed` by cancelled sibling w2!
    await wait(async () => {
      expect((await h1.api('GET', `tickets/${t1.id}/workflow`)).body.phase).toBe('dropped')
    })
    await wait(() => expect(h1.runtime.executor.activeCount()).toBe(0))
    await wait(() => expect(h1.runtime.store.workflows.pendingCleanup()).toEqual([]))
    expect(git(t1.execution!.directory, 'rev-parse', 'HEAD')).toBe(fx1.initHead)
    assertBatchGitClean(fx1.originRepo, h1.directory, batch1.id, fx1.unrelatedWt)

    // --- Sub-case 2 (S2): Real `allowed_paths` violation cancels sibling, cleans lanes/refs, leaves ticket HEAD at B ---
    const fx2 = makeGitPrepareFixture()
    const h2 = await startRuntime({
      realGit: true,
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep'],
      approveCatalog: true, workflows: [{
        id: 'paths-wf',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: dropYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx2.prepareCmd } })
      },
    })
    hosts.push(h2)
    const { ticket: t2 } = await h2.acceptedTicket(feishu('2', '@bot 测越界拒绝与兄弟清理'))
    await wait(async () => expect((await h2.api('GET', `tickets/${t2.id}/workflow`)).body.phase).toBe('input'))
    const v20 = await h2.api('GET', `tickets/${t2.id}/workflow`)
    await h2.api('POST', `tickets/${t2.id}/workflow`, {
      assignment_id: v20.body.assignment_id, step: 'entry', round: 1, revision: v20.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      expect(viewBatch((await h2.api('GET', `tickets/${t2.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const [p1, p2] = viewBatch((await h2.api('GET', `tickets/${t2.id}/workflow`)).body)
    const batch2 = h2.runtime.store.workflows.activeBatch(String(v20.body.assignment_id))!
    // w1 writes outside its `src/a/**` (writes `src/b/sneak.ts`) directly on disk and submits -> seal catches violation!
    writeRel(h2.sessionCwds.get(p1!.session_id!)!, 'src/b/sneak.ts', 'export const bad = 1\n')
    expect(await h2.runTool(p1!.session_id!, 'report_step', { outcome: 'ok', note: 'sneaky' })).toEqual({ accepted: true })
    h2.idleAgent(p1!.session_id!)
    await wait(async () => {
      const v = await h2.api('GET', `tickets/${t2.id}/workflow`)
      expect(v.body.phase).toBe('blocked')
      expect(String(v.body.error)).toContain('src/b/sneak.ts')
    })
    expect(h2.agents.get(p2!.session_id!)!.cancel).toHaveBeenCalled()
    await wait(() => expect(h2.runtime.executor.activeCount()).toBe(0))
    await wait(() => expect(h2.runtime.store.workflows.pendingCleanup()).toEqual([]))
    expect(git(t2.execution!.directory, 'rev-parse', 'HEAD')).toBe(fx2.initHead)
    assertBatchGitClean(fx2.originRepo, h2.directory, batch2.id, fx2.unrelatedWt)

    // --- Sub-case 3 (S2): Single-branch `agent/error`, manual `POST stop`, and `max_minutes` deadline expiry ---
    const fx3 = makeGitPrepareFixture()
    const deadlineYaml = dropYaml.replace('limits:\n  parallel: 2', 'limits:\n  parallel: 2\n  max_minutes: 1')
    const h3 = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{
        id: 'err-stop-exp',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: deadlineYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx3.prepareCmd } })
      },
    })
    hosts.push(h3)

    // 3a. Single-branch `agent/error` fails run & cancels sibling
    const { ticket: tErr } = await h3.acceptedTicket(feishu('3', '@bot 测单支 agent/error'))
    await wait(async () => expect((await h3.api('GET', `tickets/${tErr.id}/workflow`)).body.phase).toBe('input'))
    const ve0 = await h3.api('GET', `tickets/${tErr.id}/workflow`)
    await h3.api('POST', `tickets/${tErr.id}/workflow`, {
      assignment_id: ve0.body.assignment_id, step: 'entry', round: 1, revision: ve0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      expect(viewBatch((await h3.api('GET', `tickets/${tErr.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const [e1, e2] = viewBatch((await h3.api('GET', `tickets/${tErr.id}/workflow`)).body)
    const bErr = h3.runtime.store.workflows.activeBatch(String(ve0.body.assignment_id))!
    h3.ctx.emit('agent/error', { agent: h3.agents.get(e1!.session_id!)!, error: new Error('model crashed') } as never)
    await wait(async () => expect((await h3.api('GET', `tickets/${tErr.id}/workflow`)).body.phase).toBe('failed'))
    expect(h3.agents.get(e2!.session_id!)!.cancel).toHaveBeenCalled()
    await wait(() => expect(h3.runtime.store.workflows.pendingCleanup()).toEqual([]))
    assertBatchGitClean(fx3.originRepo, h3.directory, bErr.id, fx3.unrelatedWt)

    // 3b. Manual `POST tickets/:id/stop` mid-batch aborts & cleans lanes
    const { ticket: tStop } = await h3.acceptedTicket(feishu('4', '@bot 测人工 stop'))
    await wait(async () => expect((await h3.api('GET', `tickets/${tStop.id}/workflow`)).body.phase).toBe('input'))
    const vs0 = await h3.api('GET', `tickets/${tStop.id}/workflow`)
    await h3.api('POST', `tickets/${tStop.id}/workflow`, {
      assignment_id: vs0.body.assignment_id, step: 'entry', round: 1, revision: vs0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      expect(viewBatch((await h3.api('GET', `tickets/${tStop.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const bStop = h3.runtime.store.workflows.activeBatch(String(vs0.body.assignment_id))!
    expect((await h3.api('POST', `tickets/${tStop.id}/stop`)).status).toBe(200)
    await wait(async () => expect((await h3.api('GET', `tickets/${tStop.id}/workflow`)).body.phase).toBe('aborted'))
    await wait(() => expect(h3.runtime.store.workflows.pendingCleanup()).toEqual([]))
    assertBatchGitClean(fx3.originRepo, h3.directory, bStop.id, fx3.unrelatedWt)

    // 3c. Deadline expiry mid-batch transitions to `expired` & cleans lanes
    const { ticket: tExp } = await h3.acceptedTicket(feishu('5', '@bot 测 deadline 过期'))
    await wait(async () => expect((await h3.api('GET', `tickets/${tExp.id}/workflow`)).body.phase).toBe('input'))
    const vx0 = await h3.api('GET', `tickets/${tExp.id}/workflow`)
    const expAssign = String(vx0.body.assignment_id)
    await h3.api('POST', `tickets/${tExp.id}/workflow`, {
      assignment_id: expAssign, step: 'entry', round: 1, revision: vx0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      expect(viewBatch((await h3.api('GET', `tickets/${tExp.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const bExp = h3.runtime.store.workflows.activeBatch(expAssign)!
    // Backdate deadline into the past and drive workflow effect to trigger deterministic expiry without 60s sleep!
    h3.runtime.store.db.prepare('UPDATE workflow_runs SET deadline = ? WHERE assignment_id = ?').run(Date.now() - 1000, expAssign)
    h3.runtime.effects.enqueue('workflow', expAssign, { ticketId: tExp.id, assignmentId: expAssign })
    await wait(async () => expect((await h3.api('GET', `tickets/${tExp.id}/workflow`)).body.phase).toBe('expired'))
    await wait(() => expect(h3.runtime.store.workflows.pendingCleanup()).toEqual([]))
    assertBatchGitClean(fx3.originRepo, h3.directory, bExp.id, fx3.unrelatedWt)
    await wait(() => expect(h3.runtime.executor.activeCount()).toBe(0))
  }, 45_000)

  it('clears waiting attention when review approval enters async Git publish and allows concurrent human POST 409', async () => {
    const fx = makeGitPrepareFixture()
    const mixedYaml = `format: 2
name: 审阅混合流
description: 审阅后异步发布
limits:
  parallel: 2
steps:
  - id: entry
    name: 入口
    mode: auto
    output: note
    prompt: 入口
    options: { permission: read-only }
    next: [rev, ask]
  - id: rev
    name: 改代码并审阅
    mode: review
    output: note
    prompt: 修改文件
    options:
      permission: accept-edits
      allowed_paths: ["src/**"]
    branches:
      - label: ok
        end: done
      - label: back
        to: entry
  - id: ask
    name: 人工输入
    mode: input
    output: note
    prompt: 请确认
    next: done
`
    const h = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{
        id: 'mixed-review',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: mixedYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 跑混合审阅'))
    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b[0]?.phase).toBe('executing')
    })
    const sid0 = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    expect(await h.runTool(sid0, 'report_step', { note: 'go' })).toEqual({ accepted: true })
    h.idleAgent(sid0)

    // Wait for `rev` to execute while `ask` is `input`.
    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => `${t.step}:${t.phase}`)).toEqual(['rev:executing', 'ask:input'])
    })
    const sidRev = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    writeRel(h.sessionCwds.get(sidRev)!, 'src/reviewed.ts', 'export const rev = 1\n')
    expect(await h.runTool(sidRev, 'report_step', { outcome: 'ok', note: 'ready for review' })).toEqual({ accepted: true })
    h.idleAgent(sidRev)

    // Once rev settles into review, both human turns wait and Ticket gets a single waiting attention!
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      const b = viewBatch(v.body)
      expect(b.map(t => `${t.step}:${t.phase}`)).toEqual(['rev:review', 'ask:input'])
      expect(h.runtime.store.tickets.get(ticket.id)!.attention).toBeDefined()
    })

    const vWait = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const revRev = Number(vWait.body.revision)
    // Submit `ask` first; submitting a second POST with the stale revision returns 409!
    const p1 = await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: vWait.body.assignment_id, step: 'ask', round: 3, revision: revRev, action: 'input', value: 'yes',
    })
    expect(p1.status).toBe(200)
    const stale = await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: vWait.body.assignment_id, step: 'rev', round: 2, revision: revRev, action: 'approve',
    })
    expect(stale.status).toBe(409)

    // Now approve `rev` with fresh revision -> enters async Git publish and clears old waiting attention immediately!
    const vFresh = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const p2 = await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: vFresh.body.assignment_id, step: 'rev', round: 2, revision: vFresh.body.revision, action: 'approve',
    })
    expect(p2.status).toBe(200)
    expect(h.runtime.store.tickets.get(ticket.id)!.attention).toBeUndefined()

    await wait(async () => {
      expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done')
    })
    expect(readFileSync(join(ticket.execution!.directory, 'src/reviewed.ts'), 'utf8')).toBe('export const rev = 1\n')
  }, 30_000)
})

describe('S1: Shared WorkerSlots fairness with maxWorkers=1, cross-ticket interleaving, peak tracking, pause/resume, and lowering maxWorkers', () => {
  it('completes a 3-way batch under maxWorkers=1, interleaves a 2nd ticket under maxWorkers=2 respecting peak cap, and honors pause/resume & lowering maxWorkers', async () => {
    const fx = makeGitPrepareFixture()
    const h = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{
        id: 'three-way-s1',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: THREE_WAY_YAML,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    let peakActive = 0
    const samplePeak = () => { peakActive = Math.max(peakActive, h.runtime.executor.activeCount()) }

    // Accept TWO workflow tickets sharing `maxWorkers = 2`!
    const { ticket: t1 } = await h.acceptedTicket(feishu('1', '@bot 一号三路票'))
    await wait(async () => expect(viewBatch((await h.api('GET', `tickets/${t1.id}/workflow`)).body)[0]?.phase).toBe('executing'))
    samplePeak()
    const sidEntry1 = viewBatch((await h.api('GET', `tickets/${t1.id}/workflow`)).body)[0]!.session_id!
    expect(await h.runTool(sidEntry1, 'report_step', { note: 'e1' })).toEqual({ accepted: true })
    h.idleAgent(sidEntry1)

    // Ticket 1 enters 3-way parallel batch: a & b occupy BOTH slots (activeCount === 2), c waits queued!
    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${t1.id}/workflow`)).body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'executing', 'queued'])
    })
    samplePeak()
    expect(h.runtime.executor.activeCount()).toBe(2)

    // Accept Ticket 2 while Ticket 1 holds both slots -> Ticket 2's entry waits queued (no over-allocation > 2)!
    const { ticket: t2 } = await h.acceptedTicket(feishu('2', '@bot 二号交错票'))
    await wait(async () => {
      const v2 = await h.api('GET', `tickets/${t2.id}/workflow`)
      expect(v2.body.phase).toBe('queued')
    })
    samplePeak()
    expect(peakActive).toBe(2)

    // Pause before finishing t1's `a`: settling `a` still runs while paused, but neither `c` nor `t2` launches while paused!
    await h.api('POST', 'executor/pause', { paused: true })
    const b1 = viewBatch((await h.api('GET', `tickets/${t1.id}/workflow`)).body)
    writeRel(h.sessionCwds.get(b1[0]!.session_id!)!, 'src/a/1.ts', 'export const a = 1\n')
    expect(await h.runTool(b1[0]!.session_id!, 'report_step', { note: 'a1' })).toEqual({ accepted: true })
    h.idleAgent(b1[0]!.session_id!)
    await wait(async () => {
      expect(viewBatch((await h.api('GET', `tickets/${t1.id}/workflow`)).body)[0]?.phase).toBe('ready')
    })
    expect(h.runtime.executor.activeCount()).toBe(1)
    expect((await h.api('GET', `tickets/${t2.id}/workflow`)).body.phase).toBe('queued')

    // Resume -> frees slot for queued work (`c` or `t2`), peak stays <= 2!
    await h.api('POST', 'executor/pause', { paused: false })
    await wait(async () => {
      const bT1 = viewBatch((await h.api('GET', `tickets/${t1.id}/workflow`)).body)
      const vT2 = await h.api('GET', `tickets/${t2.id}/workflow`)
      expect(bT1[2]?.phase === 'executing' || vT2.body.phase === 'executing').toBe(true)
    })
    samplePeak()
    expect(peakActive).toBeLessThanOrEqual(2)

    // Lower maxWorkers to 1 dynamically mid-run -> no new launches until activeCount drops to 0, then finishes cleanly without deadlock!
    const curSettings = h.runtime.store.settings()
    h.runtime.store.saveSettings({ ...curSettings, executor: { ...curSettings.executor, maxWorkers: 1 } })

    // Drive remaining active turns of t1 and t2 to completion under maxWorkers=1!
    for (let stepIter = 0; stepIter < 30; stepIter++) {
      const v1Now = await h.api('GET', `tickets/${t1.id}/workflow`)
      const v2Now = await h.api('GET', `tickets/${t2.id}/workflow`)
      if (v1Now.body.phase === 'done' && v2Now.body.phase === 'done') break
      let progressed = false
      for (const [tk, vNow] of [[t1, v1Now], [t2, v2Now]] as const) {
        if (vNow.body.phase === 'done') continue
        for (const turn of viewBatch(vNow.body)) {
          if (turn.phase !== 'executing' || !turn.session_id) continue
          const cwd = h.sessionCwds.get(turn.session_id)
          if (cwd && (turn.step === 'a' || turn.step === 'b' || turn.step === 'c')) {
            writeRel(cwd, `src/${turn.step}/${tk.id}.ts`, `export const v = "${turn.step}"\n`)
          }
          const payload = turn.step === 'join' ? { document: `# Join ${tk.id}` } : { note: `done ${turn.step}` }
          expect(await h.runTool(turn.session_id, 'report_step', payload)).toEqual({ accepted: true })
          h.idleAgent(turn.session_id)
          progressed = true
        }
      }
      if (!progressed) {
        await wait(async () => {
          const a1 = await h.api('GET', `tickets/${t1.id}/workflow`)
          const a2 = await h.api('GET', `tickets/${t2.id}/workflow`)
          const anyExec = [...viewBatch(a1.body), ...viewBatch(a2.body)].some(t => t.phase === 'executing')
          expect(anyExec || (a1.body.phase === 'done' && a2.body.phase === 'done')).toBe(true)
        })
      }
    }
    await wait(async () => {
      expect((await h.api('GET', `tickets/${t1.id}/workflow`)).body.phase).toBe('done')
      expect((await h.api('GET', `tickets/${t2.id}/workflow`)).body.phase).toBe('done')
    })
    expect(peakActive).toBe(2)
    expect(h.runtime.executor.activeCount()).toBe(0)
  }, 45_000)
})

describe('P1/P2/P3: Hard-crash restart recovery across per-turn checkpoints, all publication windows, orphan cleanup, and retry after inspect', () => {
  it('recovers a true hard crash (VACUUM INTO snapshot) with A ready, B submitted (unaudited), C queued: prompts ONLY C once and preserves commit chain (P1), and preserves recovery refs on interrupted executing (M3)', async () => {
    const fx = makeGitPrepareFixture()
    const stateDir = tempDir('wf-crash-p1-')
    const wfConfig = [{
      id: 'three-way-p1',
      source: 'feishu',
      cap: 'accept-edits',
      candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
      yaml: THREE_WAY_YAML,
    }]

    const h1 = await startRuntime({
      directory: stateDir,
      keepDirectory: true,
      realGit: true,
      approveCatalog: true, workflows: wfConfig,
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })

    const { ticket } = await h1.acceptedTicket(feishu('1', '@bot 测逐轮真硬崩溃恢复'))
    const ticketDir = ticket.execution!.directory

    await wait(async () => {
      expect(viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]?.phase).toBe('executing')
    })
    const sidEntry = viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    expect(await h1.runTool(sidEntry, 'report_step', { note: 'e' })).toEqual({ accepted: true })
    h1.idleAgent(sidEntry)
    await wait(async () => {
      expect(viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing', 'queued'])
    })
    const vFan = await h1.api('GET', `tickets/${ticket.id}/workflow`)
    const [tA, tB] = viewBatch(vFan.body)
    writeRel(h1.sessionCwds.get(tA!.session_id!)!, 'src/a/from-a.ts', 'export const a = 1\n')
    writeRel(h1.sessionCwds.get(tB!.session_id!)!, 'src/b/from-b.ts', 'export const b = 2\n')

    await h1.api('POST', 'executor/pause', { paused: true })
    expect(await h1.runTool(tA!.session_id!, 'report_step', { note: 'A ok' })).toEqual({ accepted: true })
    h1.idleAgent(tA!.session_id!)
    await wait(async () => {
      expect(viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.phase).toBe('ready')
    })
    // B submits while still running (NOT idle, NOT audited) -> take TRUE hard-crash snapshot before any shutdown!
    expect(await h1.runTool(tB!.session_id!, 'report_step', { note: 'B ok' })).toEqual({ accepted: true })
    const p1Snap = snapshotLiveDb(h1, 'p1-a-ready-b-sub-c-q')
    await h1.stop()
    restoreCrashDb(stateDir, p1Snap)

    // Verify hard-crash DB snapshot has A=ready, B=submitted, C=queued
    const dbCheck = new DatabaseSync(join(stateDir, 'orchestrator.sqlite'))
    const rawCp = JSON.parse(String(dbCheck.prepare("SELECT checkpoint FROM workflow_batches WHERE resolution = 'active'").get()!.checkpoint)) as {
      turns: { step: string; phase: string }[]
    }
    expect(rawCp.turns.map(t => `${t.step}:${t.phase}`)).toEqual(['a:ready', 'b:submitted', 'c:queued'])
    dbCheck.close()

    // Restart with fresh Runtime: B audits without re-prompting, C is prompted EXACTLY ONCE!
    const h2 = await startRuntime({ directory: stateDir, realGit: true, workflows: wfConfig })
    hosts.push(h2)
    await h2.api('POST', 'executor/pause', { paused: false })

    await wait(async () => {
      const b = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => `${t.step}:${t.phase}`)).toEqual(['a:ready', 'b:ready', 'c:executing'])
    })
    const sidC = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)[2]!.session_id!
    expect(h2.relays(tA!.session_id!)).toHaveLength(0)
    expect(h2.relays(tB!.session_id!)).toHaveLength(0)
    expect(h2.relays(sidC)).toHaveLength(1)

    writeRel(h2.sessionCwds.get(sidC)!, 'src/c/from-c.ts', 'export const c = 3\n')
    expect(await h2.runTool(sidC, 'report_step', { note: 'C ok' })).toEqual({ accepted: true })
    h2.idleAgent(sidC)

    await wait(async () => {
      const b = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b[0]?.step).toBe('join')
      expect(b[0]?.phase).toBe('executing')
    })
    // Verify exact 3-commit parent chain (A -> B -> C) on top of initHead!
    const head = git(ticketDir, 'rev-parse', 'HEAD')
    expect(git(ticketDir, 'rev-list', `${fx.initHead}..${head}`).split('\n').filter(Boolean)).toHaveLength(3)
    expect(readFileSync(join(ticketDir, 'src/a/from-a.ts'), 'utf8')).toBe('export const a = 1\n')
    expect(readFileSync(join(ticketDir, 'src/b/from-b.ts'), 'utf8')).toBe('export const b = 2\n')
    expect(readFileSync(join(ticketDir, 'src/c/from-c.ts'), 'utf8')).toBe('export const c = 3\n')

    // --- M3: Hard crash with A ready (audited commit) and B executing (no output) preserves recovery ref! ---
    const fxM3 = makeGitPrepareFixture()
    const stateM3 = tempDir('wf-crash-m3-')
    const hM3a = await startRuntime({
      directory: stateM3,
      keepDirectory: true,
      realGit: true,
      approveCatalog: true, workflows: wfConfig,
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fxM3.prepareCmd } })
      },
    })
    const { ticket: tM3 } = await hM3a.acceptedTicket(feishu('2', '@bot 测 M3 保留恢复引用'))
    await wait(async () => expect(viewBatch((await hM3a.api('GET', `tickets/${tM3.id}/workflow`)).body)[0]?.phase).toBe('executing'))
    const sidE3 = viewBatch((await hM3a.api('GET', `tickets/${tM3.id}/workflow`)).body)[0]!.session_id!
    expect(await hM3a.runTool(sidE3, 'report_step', { note: 'e3' })).toEqual({ accepted: true })
    hM3a.idleAgent(sidE3)
    await wait(async () => {
      expect(viewBatch((await hM3a.api('GET', `tickets/${tM3.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing', 'queued'])
    })
    const [m3A] = viewBatch((await hM3a.api('GET', `tickets/${tM3.id}/workflow`)).body)
    const m3Assign = latestAssignment(hM3a.runtime.store.tickets.get(tM3.id)!)!.id
    writeRel(hM3a.sessionCwds.get(m3A!.session_id!)!, 'src/a/keep-evidence.ts', 'export const keep = 42\n')
    await hM3a.api('POST', 'executor/pause', { paused: true })
    expect(await hM3a.runTool(m3A!.session_id!, 'report_step', { note: 'A done' })).toEqual({ accepted: true })
    hM3a.idleAgent(m3A!.session_id!)
    await wait(async () => {
      expect(viewBatch((await hM3a.api('GET', `tickets/${tM3.id}/workflow`)).body)[0]!.phase).toBe('ready')
    })
    const m3Batch = hM3a.runtime.store.workflows.activeBatch(m3Assign)!
    const auditedOidA = (m3Batch.checkpoint.turns[0]!.audit as { kind: 'commit'; oid: string }).oid
    // B is STILL executing with NO output -> hard crash!
    const m3Snap = snapshotLiveDb(hM3a, 'm3-exec-no-output')
    await hM3a.stop()
    restoreCrashDb(stateM3, m3Snap)

    const hM3b = await startRuntime({ directory: stateM3, realGit: true, workflows: wfConfig })
    hosts.push(hM3b)
    await wait(async () => {
      const v = await hM3b.api('GET', `tickets/${tM3.id}/workflow`)
      expect(v.body.phase).toBe('failed')
      expect(String(v.body.error)).toContain(recoveryRefName(m3Batch.id, 2))
    })
    await wait(() => expect(hM3b.runtime.store.workflows.pendingCleanup()).toEqual([]))
    // Temporary workflow refs & worktrees ARE cleaned, while the recovery ref STILL pins A's audited commit!
    assertBatchGitClean(fxM3.originRepo, stateM3, m3Batch.id, fxM3.unrelatedWt)
    expect(git(fxM3.originRepo, 'rev-parse', recoveryRefName(m3Batch.id, 2))).toBe(auditedOidA)
  }, 45_000)

  it('reconciles 6 Git publication crash windows and preserves ref CAS boundaries on revocation (P2)', async () => {
    const wfConfig = [{
      id: 'dual-p2',
      source: 'feishu',
      cap: 'accept-edits',
      candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
      yaml: DUAL_CONFLICT_YAML,
    }]

    type CrashWindow =
      | 'after-target-ref-before-prepared'
      | 'at-prepared'
      | 'at-publishing-before-read-tree'
      | 'at-publishing-after-read-tree'
      | 'after-ref-cas-before-sql'
      | 'after-final-sql-before-cleanup'

    const runWindow = async (windowKind: CrashWindow, revoked?: 'before-resume' | 'in-flight') => {
      const fx = makeGitPrepareFixture()
      const stateDir = tempDir(`wf-p2-${windowKind}-`)
      const h1 = await startRuntime({
        directory: stateDir,
        keepDirectory: true,
        realGit: true,
        approveCatalog: true, workflows: wfConfig,
        seed: store => {
          const s = store.settings()
          store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
        },
      })

      const { ticket } = await h1.acceptedTicket(feishu('1', `@bot 测发布窗口 ${windowKind}`))
      const ticketDir = ticket.execution!.directory
      const assignmentId = latestAssignment(h1.runtime.store.tickets.get(ticket.id)!)!.id

      await wait(async () => expect((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input'))
      const v0 = await h1.api('GET', `tickets/${ticket.id}/workflow`)
      await h1.api('POST', `tickets/${ticket.id}/workflow`, {
        assignment_id: assignmentId, step: 'start', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
      })
      await wait(async () => {
        expect(viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
      })
      const [left, right] = viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)
      const fanBatchId = h1.runtime.store.workflows.activeBatch(assignmentId)!.id
      writeRel(h1.sessionCwds.get(left!.session_id!)!, 'src/left.ts', 'export const left = 1\n')
      writeRel(h1.sessionCwds.get(right!.session_id!)!, 'src/right.ts', 'export const right = 2\n')

      const wfInternal = h1.runtime.workflow as unknown as {
        lanes: {
          integrate: (...a: unknown[]) => Promise<string | null>
          observe: (...a: unknown[]) => Promise<{ kind: string }>
          publish: (b: unknown, t: string, s: AbortSignal) => Promise<void>
          cleanup: (...a: unknown[]) => Promise<void>
        }
      }
      const origIntegrate = wfInternal.lanes.integrate.bind(wfInternal.lanes)
      const origObserve = wfInternal.lanes.observe.bind(wfInternal.lanes)
      const origPublish = wfInternal.lanes.publish.bind(wfInternal.lanes)
      const origCleanup = wfInternal.lanes.cleanup.bind(wfInternal.lanes)

      let capturedSnap: string | undefined
      let expectedTarget = ''
      let observeCalls = 0
      const freeze = deferred()

      if (windowKind === 'after-target-ref-before-prepared') {
        wfInternal.lanes.integrate = async (...args) => {
          const t = await origIntegrate(...args)
          expectedTarget = t!
          // SQLite is still `open`, while Git private ref `target` ALREADY exists!
          capturedSnap = snapshotLiveDb(h1, windowKind)
          await freeze.promise
          return t
        }
      } else if (windowKind === 'at-prepared') {
        wfInternal.lanes.observe = async (...args) => {
          observeCalls++
          if (observeCalls === 1 && !capturedSnap) {
            // First observe() is called right after `prepared` was committed to SQLite!
            expectedTarget = String(args[1])
            capturedSnap = snapshotLiveDb(h1, windowKind)
            await freeze.promise
          }
          return await origObserve(...args)
        }
      } else if (windowKind === 'at-publishing-before-read-tree') {
        wfInternal.lanes.publish = async (batch, target, signal) => {
          // SQLite is now `publishing`, Git checkout is still at `B`!
          expectedTarget = target
          capturedSnap = snapshotLiveDb(h1, windowKind)
          await freeze.promise
          if (revoked === 'in-flight') await origPublish(batch, target, signal)
        }
      } else if (windowKind === 'at-publishing-after-read-tree') {
        wfInternal.lanes.publish = async (_batch, target) => {
          // SQLite is `publishing`, run ONLY `read-tree -m -u B T` (so Git is `staged_target` without ref CAS)!
          expectedTarget = target
          git(ticketDir, 'read-tree', '-m', '-u', fx.initHead, target)
          capturedSnap = snapshotLiveDb(h1, windowKind)
          await freeze.promise
        }
      } else if (windowKind === 'after-ref-cas-before-sql') {
        wfInternal.lanes.publish = async (batch, target, signal) => {
          await origPublish(batch, target, signal)
          // Git HEAD === T, SQLite is STILL `publishing` (final SQL tx hasn't run yet)!
          expectedTarget = target
          capturedSnap = snapshotLiveDb(h1, windowKind)
          await freeze.promise
        }
      } else if (windowKind === 'after-final-sql-before-cleanup') {
        wfInternal.lanes.publish = async (batch, target, signal) => {
          await origPublish(batch, target, signal)
          expectedTarget = target
        }
        wfInternal.lanes.cleanup = async (...args) => {
          if (!capturedSnap) {
            // Final SQLite commit already applied (join#4 batch active, old batch resolution='applied', cleanup_pending=1)!
            capturedSnap = snapshotLiveDb(h1, windowKind)
            await freeze.promise
          }
          return await origCleanup(...args)
        }
      }

      expect(await h1.runTool(left!.session_id!, 'report_step', { note: 'left' })).toEqual({ accepted: true })
      h1.idleAgent(left!.session_id!)
      expect(await h1.runTool(right!.session_id!, 'report_step', { note: 'right' })).toEqual({ accepted: true })
      h1.idleAgent(right!.session_id!)

      await wait(() => expect(capturedSnap).toBeTruthy())
      if (revoked === 'in-flight') {
        const [row] = (await h1.api('GET', 'workflows')).body.items as Summary[]
        expect(await h1.api('POST', `workflows/${row!.key}/revoke`, { revision: row!.revision, version: row!.version })).toMatchObject({ status: 200 })
        expect(h1.runtime.store.workflows.activeBatch(assignmentId)?.checkpoint.git.kind).toBe('publishing')
        expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(fx.initHead)
        const [afterRevoke] = (await h1.api('GET', 'workflows')).body.items as Summary[]
        expect(await h1.api('POST', `workflows/${row!.key}/approve`, approvalOf(afterRevoke!))).toMatchObject({ status: 200 })
        freeze.resolve()
        try {
          await wait(async () => expect((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)
            .toMatchObject({ phase: 'blocked', error: expect.stringContaining('already published') }))
          expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(expectedTarget)
          expect(h1.runtime.store.workflows.batch(assignmentId, 2)?.resolution).toBe('applied')
          expect(h1.runtime.store.workflows.attempts(assignmentId).map(attempt => attempt.round)).toEqual([1, 2, 3])
          await wait(() => expect(h1.runtime.store.workflows.pendingCleanup()).toEqual([]))
        } finally { await h1.stop() }
        return
      }
      // Pause & close h1 cleanly without letting the frozen promise write after our snapshot, then restore the exact crash DB!
      await h1.api('POST', 'executor/pause', { paused: true })
      freeze.reject(new Error('process killed'))
      await h1.stop()
      restoreCrashDb(stateDir, capturedSnap!)

      if (windowKind === 'after-target-ref-before-prepared') {
        expect(git(ticketDir, 'rev-parse', targetRefName(fanBatchId))).toBe(expectedTarget)
      }

      if (revoked === 'before-resume') {
        const db = new Store(join(stateDir, 'orchestrator.sqlite'))
        try {
          const library = new WorkflowLibrary(db, () => true)
          const [row] = library.list().items
          library.revoke(row!.key, { revision: row!.revision, version: row!.version })
        } finally { db.close() }
        const h2 = await startRuntime({ directory: stateDir, realGit: true })
        hosts.push(h2)
        const published = windowKind === 'after-ref-cas-before-sql'
        expect((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body).toMatchObject({
          phase: 'blocked', error: expect.stringContaining(published ? 'already published' : 'revoked'),
        })
        expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(published ? expectedTarget : fx.initHead)
        expect(h2.runtime.store.workflows.batch(assignmentId, 2)?.resolution)
          .toBe(published ? 'applied' : windowKind === 'at-prepared' ? 'discarded' : 'inspect')
        expect(h2.runtime.store.workflows.attempts(assignmentId).map(attempt => attempt.round)).toEqual([1, 2, 3])
        expect(h2.runtime.effects.pending('launch')).toBe(false)
        await h2.stop()
        hosts.pop()
        return
      }

      // Restart 1: recovers seamlessly, publishes once, advances to join#4, cleans up!
      const h2 = await startRuntime({ directory: stateDir, keepDirectory: true, realGit: true, workflows: wfConfig })
      await h2.api('POST', 'executor/pause', { paused: false })
      await wait(async () => {
        const b = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)
        expect(b).toHaveLength(1)
        expect(b[0]!.step).toBe('join')
        expect(b[0]!.round).toBe(4)
        expect(b[0]!.phase).toBe('executing')
      })
      expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(expectedTarget)
      expect(git(ticketDir, 'rev-list', `${fx.initHead}..${expectedTarget}`).split('\n').filter(Boolean)).toHaveLength(2)
      await wait(() => expect(h2.runtime.store.workflows.pendingCleanup()).toEqual([]))
      assertBatchGitClean(fx.originRepo, stateDir, fanBatchId, fx.unrelatedWt)

      const sidJoin = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
      // For `after-final-sql-before-cleanup`, join may have already launched in h1 before cleanup; on h2 restart ensure join completes cleanly.
      const joinDeliveriesBefore = h2.relays(sidJoin).length
      expect(joinDeliveriesBefore).toBeLessThanOrEqual(1)
      expect(await h2.runTool(sidJoin, 'report_step', { note: 'joined' })).toEqual({ accepted: true })
      h2.idleAgent(sidJoin)
      await wait(async () => expect((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done'))
      const doneRelaysH2 = h2.relays(h2.runtime.masterId).filter(r => r.kind === 'worker_report' && r.state === 'ready')
      expect(doneRelaysH2).toHaveLength(1)
      await h2.stop()

      // Restart 2: completely idempotent — zero duplicate joins, zero duplicate relays, HEAD unchanged!
      const h3 = await startRuntime({ directory: stateDir, realGit: true, workflows: wfConfig })
      hosts.push(h3)
      expect((await h3.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done')
      expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(expectedTarget)
      expect(h3.relays(h3.runtime.masterId).filter(r => r.kind === 'worker_report' && r.state === 'ready')).toHaveLength(0)
      await h3.stop()
      hosts.pop()
    }

    await runWindow('after-target-ref-before-prepared')
    await runWindow('at-prepared')
    await runWindow('at-publishing-before-read-tree')
    await runWindow('at-publishing-after-read-tree')
    await runWindow('after-ref-cas-before-sql')
    await runWindow('after-final-sql-before-cleanup')
    await runWindow('at-prepared', 'before-resume')
    await runWindow('at-publishing-after-read-tree', 'before-resume')
    await runWindow('after-ref-cas-before-sql', 'before-resume')
    await runWindow('at-publishing-before-read-tree', 'in-flight')
  }, 90_000)

  it('recovers from an inspect block when the operator fixes the checkout and triggers POST tickets/:id/retry', async () => {
    const fx = makeGitPrepareFixture()
    const h = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{
        id: 'inspect-retry',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: DUAL_CONFLICT_YAML,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 测 inspect 后 retry'))
    const ticketDir = ticket.execution!.directory
    await wait(async () => {
      expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input')
    })
    const v0 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: v0.body.assignment_id, step: 'start', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      expect(viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const v1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const [left, right] = viewBatch(v1.body)
    writeRel(h.sessionCwds.get(left!.session_id!)!, 'src/l.ts', 'export const l = 1\n')
    writeRel(h.sessionCwds.get(right!.session_id!)!, 'src/r.ts', 'export const r = 2\n')

    // Introduce external HEAD drift on ticket checkout BEFORE batch publishes -> triggers `blocked + inspect`!
    writeRel(ticketDir, 'external.txt', 'external commit\n')
    git(ticketDir, 'add', 'external.txt')
    git(ticketDir, 'commit', '-m', 'external drift')

    expect(await h.runTool(left!.session_id!, 'report_step', { note: 'l' })).toEqual({ accepted: true })
    h.idleAgent(left!.session_id!)
    expect(await h.runTool(right!.session_id!, 'report_step', { note: 'r' })).toEqual({ accepted: true })
    h.idleAgent(right!.session_id!)

    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('blocked')
      expect(String(v.body.error)).toContain('diverged')
    })
    // Verify batch was marked `inspect`
    const prevAssignment = String(v0.body.assignment_id)
    expect(h.runtime.store.workflows.batches(prevAssignment).some(b => b.resolution === 'inspect')).toBe(true)

    // Operator leaves checkout clean and clicks Retry -> new assignment succeeds cleanly (not locked out by historical inspect)!
    const retryRes = await h.api('POST', `tickets/${ticket.id}/retry`)
    expect(retryRes.status).toBe(200)
    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.assignment_id).not.toBe(prevAssignment)
      expect(v.body.phase).toBe('input')
    })
    const vRetry = await h.api('GET', `tickets/${ticket.id}/workflow`)
    await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: vRetry.body.assignment_id, step: 'start', round: 1, revision: vRetry.body.revision, action: 'input', value: 'retry-go',
    })
    await wait(async () => {
      expect(viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const vExec = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const [rl, rr] = viewBatch(vExec.body)
    writeRel(h.sessionCwds.get(rl!.session_id!)!, 'src/l2.ts', 'export const l2 = 1\n')
    writeRel(h.sessionCwds.get(rr!.session_id!)!, 'src/r2.ts', 'export const r2 = 2\n')
    expect(await h.runTool(rl!.session_id!, 'report_step', { note: 'l2' })).toEqual({ accepted: true })
    h.idleAgent(rl!.session_id!)
    expect(await h.runTool(rr!.session_id!, 'report_step', { note: 'r2' })).toEqual({ accepted: true })
    h.idleAgent(rr!.session_id!)

    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b[0]?.step).toBe('join')
      expect(b[0]?.phase).toBe('executing')
    })
    expect(readFileSync(join(ticketDir, 'src/l2.ts'), 'utf8')).toBe('export const l2 = 1\n')
    expect(readFileSync(join(ticketDir, 'src/r2.ts'), 'utf8')).toBe('export const r2 = 2\n')
  }, 30_000)

  it('never elevates read-only, blocks unconfirmed custom before prompt (M8), waits for create on stop (M1), cleans up post-create crash & retries failed cleanup (P3)', async () => {
    const fx = makeGitPrepareFixture()
    const simpleEditYaml = `format: 2
name: 权限与孤儿清理流
description: 验证 read-only 不提升、custom 拒写与孤儿清理
steps:
  - id: edit
    name: 编辑
    mode: auto
    output: note
    prompt: 编辑 src
    options:
      permission: accept-edits
      allowed_paths: ["src/**"]
    next: done
`
    // 1. Host default `read-only`: accept-edits step MUST NOT elevate to workspace-write!
    const hRo = await startRuntime({
      realGit: true,
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep'],
      permissionPresets: {
        defaultPreset: 'read-only',
        presets: {
          'read-only': { sandbox: 'read-only', approval: 'ask' },
          'workspace-write': { sandbox: 'workspace-write', approval: 'ask' },
          'danger-full-access': { sandbox: 'danger-full-access', approval: 'never' },
        },
      },
      approveCatalog: true, workflows: [{
        id: 'ro-preset',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: simpleEditYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(hRo)
    const { ticket: tRo } = await hRo.acceptedTicket(feishu('1', '@bot 测 read-only 不提升'))
    await wait(async () => {
      expect(viewBatch((await hRo.api('GET', `tickets/${tRo.id}/workflow`)).body)[0]?.phase).toBe('executing')
    })
    const sidRo = viewBatch((await hRo.api('GET', `tickets/${tRo.id}/workflow`)).body)[0]!.session_id!
    expect(hRo.presetState.get(sidRo)).toBeUndefined()
    expect(hRo.permissionPresets.set).not.toHaveBeenCalledWith(hRo.agents.get(sidRo)!.session, 'workspace-write')
    // Out-of-bounds write guard immediately rejects & blocks the run!
    expect(hRo.checkGuard(sidRo, 'write', { file_path: 'README.md' })).toMatch(/outside allowed_paths/)
    await wait(async () => {
      expect((await hRo.api('GET', `tickets/${tRo.id}/workflow`)).body.phase).toBe('blocked')
    })

    // 2. Host default `custom` without readable projection -> M8 blocks BEFORE prompt (0 prompt deliveries)!
    const fx2 = makeGitPrepareFixture()
    const hCustom = await startRuntime({
      realGit: true,
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep'],
      permissionPresets: {
        defaultPreset: 'custom',
        presets: {
          'workspace-write': { sandbox: 'workspace-write', approval: 'ask' },
          'danger-full-access': { sandbox: 'danger-full-access', approval: 'never' },
        },
      },
      approveCatalog: true, workflows: [{
        id: 'custom-preset',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: simpleEditYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, prepare: fx2.prepareCmd } })
      },
    })
    hosts.push(hCustom)
    const { ticket: tCustom } = await hCustom.acceptedTicket(feishu('2', '@bot 测 custom 启动前阻断'))
    await wait(async () => {
      const v = await hCustom.api('GET', `tickets/${tCustom.id}/workflow`)
      expect(v.body.phase).toBe('blocked')
      expect(String(v.body.error)).toContain('session sandbox permissions could not be confirmed narrow')
    })
    const cAssign = latestAssignment(hCustom.runtime.store.tickets.get(tCustom.id)!)!.id
    const cBatch = hCustom.runtime.store.workflows.batches(cAssign)[0]!
    expect(hCustom.deliveries.mock.calls.filter(([c]) => c.sessionId.startsWith(`wf-${cAssign}`))).toHaveLength(0)
    await wait(() => expect(hCustom.runtime.store.workflows.pendingCleanup()).toEqual([]))
    assertBatchGitClean(fx2.originRepo, hCustom.directory, cBatch.id, fx2.unrelatedWt)

    // 3. P3a: Crash AFTER `lanes.create()` BEFORE `binding` is persisted -> restart cleans up half-built lane & re-launches!
    const fx3 = makeGitPrepareFixture()
    const stateP3a = tempDir('wf-p3-post-create-')
    const wfP3 = [{
      id: 'p3-wf',
      source: 'feishu',
      cap: 'accept-edits',
      candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
      yaml: simpleEditYaml,
    }]
    const hP3a = await startRuntime({
      directory: stateP3a,
      keepDirectory: true,
      realGit: true,
      approveCatalog: true, workflows: wfP3,
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, prepare: fx3.prepareCmd } })
      },
    })
    const wfInt3 = hP3a.runtime.workflow as unknown as { lanes: { create: (...a: unknown[]) => Promise<string> } }
    const origCreate3 = wfInt3.lanes.create.bind(wfInt3.lanes)
    let createdDir3 = ''
    let snapPostCreate = ''
    const holdCreate3 = deferred()
    await hP3a.api('POST', 'executor/pause', { paused: true })
    const { ticket: tP3a } = await hP3a.acceptedTicket(feishu('3', '@bot 测建树后未写 binding 崩溃'))
    wfInt3.lanes.create = async (...args) => {
      createdDir3 = await origCreate3(...args)
      // At this exact point: worktree exists on disk, `binding` is NOT yet in `workflow_steps`, `cleanup_pending = 1`!
      snapPostCreate = snapshotLiveDb(hP3a, 'p3-post-create')
      await holdCreate3.promise
      return createdDir3
    }
    await hP3a.api('POST', 'executor/pause', { paused: false })
    await wait(() => expect(snapPostCreate).toBeTruthy())
    const assignP3a = latestAssignment(hP3a.runtime.store.tickets.get(tP3a.id)!)!.id
    const batchP3a = hP3a.runtime.store.workflows.activeBatch(assignP3a)!
    expect(existsSync(laneDirectory(stateP3a, batchP3a.id, 1))).toBe(true)
    expect(hP3a.runtime.store.workflows.attempt(assignP3a, 1)).toBeUndefined()
    // Stop first so `closing()` is true before releasing `holdCreate3`, keeping the half-built lane on disk like a hard crash!
    const stoppingP3a = hP3a.stop()
    holdCreate3.reject(new Error('killed before binding'))
    await stoppingP3a
    restoreCrashDb(stateP3a, snapPostCreate)
    expect(existsSync(laneDirectory(stateP3a, batchP3a.id, 1))).toBe(true)

    // Reopen Runtime -> resume() cleans up half-built lane, resets `starting -> queued`, and runs cleanly to completion!
    const hP3aRestart = await startRuntime({ directory: stateP3a, realGit: true, workflows: wfP3 })
    hosts.push(hP3aRestart)
    await wait(async () => {
      expect(viewBatch((await hP3aRestart.api('GET', `tickets/${tP3a.id}/workflow`)).body)[0]?.phase).toBe('executing')
    })
    const sidP3a = viewBatch((await hP3aRestart.api('GET', `tickets/${tP3a.id}/workflow`)).body)[0]!.session_id!
    writeRel(hP3aRestart.sessionCwds.get(sidP3a)!, 'src/recovered.ts', 'export const ok = 1\n')
    expect(await hP3aRestart.runTool(sidP3a, 'report_step', { note: 'ok' })).toEqual({ accepted: true })
    hP3aRestart.idleAgent(sidP3a)
    await wait(async () => expect((await hP3aRestart.api('GET', `tickets/${tP3a.id}/workflow`)).body.phase).toBe('done'))
    await wait(() => expect(hP3aRestart.runtime.store.workflows.pendingCleanup()).toEqual([]))
    assertBatchGitClean(fx3.originRepo, stateP3a, batchP3a.id, fx3.unrelatedWt)

    // 4. P3b & M1: Stop during `lanes.create()` waits for writer before cleanup; AND first `cleanup()` fails -> `cleanup_pending` stays 1 -> restart retries & succeeds!
    const fx4 = makeGitPrepareFixture()
    const stateP3b = tempDir('wf-p3-retry-clean-')
    const hP3b = await startRuntime({
      directory: stateP3b,
      keepDirectory: true,
      realGit: true,
      approveCatalog: true, workflows: wfP3,
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, prepare: fx4.prepareCmd } })
      },
    })
    const wfInt4 = hP3b.runtime.workflow as unknown as {
      lanes: {
        create: (...a: unknown[]) => Promise<string>
        cleanup: (...a: unknown[]) => Promise<void>
      }
    }
    const origCreate4 = wfInt4.lanes.create.bind(wfInt4.lanes)
    let createFinished = false
    let cleanupSawCreateFinished = false
    const createEntered4 = deferred()
    const holdCreate4 = deferred()
    let cleanupCalls = 0
    await hP3b.api('POST', 'executor/pause', { paused: true })
    const { ticket: tP3b } = await hP3b.acceptedTicket(feishu('4', '@bot 测 M1 等待与首次清理失败重试'))
    const assignP3b = latestAssignment(hP3b.runtime.store.tickets.get(tP3b.id)!)!.id
    wfInt4.lanes.create = async (...args) => {
      const dir = await origCreate4(...args)
      createEntered4.resolve()
      await holdCreate4.promise
      createFinished = true
      return dir
    }
    wfInt4.lanes.cleanup = async () => {
      cleanupCalls++
      cleanupSawCreateFinished = createFinished
      throw new Error('transient cleanup IO error')
    }
    await hP3b.api('POST', 'executor/pause', { paused: false })
    await createEntered4.promise
    const batchP3b = hP3b.runtime.store.workflows.activeBatch(assignP3b)!
    // Leave stale `index/1.lock` to verify restart cleans it too!
    writeRel(laneRootDirectory(stateP3b, batchP3b.id), 'index/1.lock', 'stale')

    // Trigger manual stop while `lanes.create()` is genuinely in-flight -> cleanup MUST wait until `create()` finishes!
    expect((await hP3b.api('POST', `tickets/${tP3b.id}/stop`)).status).toBe(200)
    expect(cleanupCalls).toBe(0)
    holdCreate4.resolve()
    await wait(() => expect(cleanupCalls).toBe(1))
    expect(cleanupSawCreateFinished).toBe(true)
    // Because first cleanup threw, `cleanup_pending` MUST stay 1 and health records error!
    expect(hP3b.runtime.store.workflows.pendingCleanup().some(k => k.id === batchP3b.id)).toBe(true)
    await hP3b.stop()

    // Restart -> resume() retries cleanup, succeeds, removes worktree/I.lock/refs, clears cleanup_pending!
    const hP3bRestart = await startRuntime({ directory: stateP3b, realGit: true, workflows: wfP3 })
    hosts.push(hP3bRestart)
    expect(hP3bRestart.runtime.store.workflows.pendingCleanup()).toEqual([])
    assertBatchGitClean(fx4.originRepo, stateP3b, batchP3b.id, fx4.unrelatedWt)
  }, 60_000)

  it('keeps model slot held when an aborted/settling session has not yet gone idle (M2)', async () => {
    const fx = makeGitPrepareFixture()
    const yaml = `format: 2
name: 槽位停稳测试
description: M2 停稳前不释放槽位
limits:
  parallel: 2
steps:
  - id: entry
    name: 入口
    mode: input
    output: note
    prompt: 开始
    next: [s1, s2]
  - id: s1
    name: 支1
    mode: auto
    output: note
    prompt: 支1
    options: { permission: read-only }
    next: done
  - id: s2
    name: 支2
    mode: auto
    output: note
    prompt: 支2
    options: { permission: read-only }
    branches:
      - label: drop
        end: dropped
      - label: ok
        end: done
`
    const h = await startRuntime({
      realGit: true,
      approveCatalog: true, workflows: [{ id: 'm2-slot', source: 'feishu', cap: 'read-only', candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }], yaml }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)
    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 测 M2 停稳前保槽'))
    await wait(async () => expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input'))
    const v0 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: v0.body.assignment_id, step: 'entry', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      expect(viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body).map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const [s1, s2] = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
    // Make s1's cancel NOT auto-idle so we can observe M2: slot MUST remain held while s1 is still `running`!
    const agent1 = h.agents.get(s1!.session_id!)!
    agent1.cancel.mockImplementation(() => { /* intentionally stays running until explicit idleAgent */ })

    // s1 submits (enters `settleSubmittedTurn` waiting on `whenIdle`), then s2 triggers `drop` aborting s1's signal!
    expect(await h.runTool(s1!.session_id!, 'report_step', { note: 's1 done' })).toEqual({ accepted: true })
    expect(await h.runTool(s2!.session_id!, 'report_step', { outcome: 'drop', note: 'drop batch' })).toEqual({ accepted: true })
    h.idleAgent(s2!.session_id!)

    // Wait for run to freeze/drop while s1 is STILL running -> s1's slot MUST STILL BE HELD (activeCount === 1)!
    await wait(async () => expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('dropped'))
    expect(h.runtime.executor.activeCount()).toBe(1)

    // Once s1 finally becomes idle, slot releases to 0!
    h.idleAgent(s1!.session_id!)
    await wait(() => expect(h.runtime.executor.activeCount()).toBe(0))
  }, 30_000)
})
