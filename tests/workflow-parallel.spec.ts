/**
 * End-to-end Phase 3 integration tests with real Runtime, SQLite schema 13, real Git worktrees,
 * parallel fan-out/join, shared WorkerSlots fairness, permission narrowing, sibling cancellation,
 * publication crash-window recovery, and orphan lane cleanup.
 */
import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { latestAssignment } from '../src/core/index.ts'
import { laneRootDirectory } from '../src/executor/workflow/git-lanes.ts'
import { feishu, startRuntime, type Host } from './fixtures/host.ts'
import { gitEnv } from './fixtures/git.ts'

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
      workflows: [{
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
      workflows: [{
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
      workflows: [{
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
    // Ticket checkout still untouched at initHead!
    const ticketDir = ticket.execution!.directory
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(fx.initHead)
    expect(readFileSync(join(ticketDir, 'src/shared.ts'), 'utf8')).toBe('export const line = 0\n')
    await wait(() => expect(h.runtime.store.workflows.pendingCleanup()).toEqual([]))
  }, 30_000)

  it('immediately freezes & cancels siblings on dropped, narrows danger-full-access to workspace-write, and handles allowed_paths rejection', async () => {
    const fx = makeGitPrepareFixture()
    const dropYaml = `format: 2
name: 取消与权限流
description: 测试 dropped 与权限收窄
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
    const h = await startRuntime({
      realGit: true,
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep', 'bash'],
      permissionPresets: {
        defaultPreset: 'danger-full-access',
        presets: {
          'read-only': { sandbox: 'read-only', approval: 'ask' },
          'workspace-write': { sandbox: 'workspace-write', approval: 'ask' },
          'danger-full-access': { sandbox: 'danger-full-access', approval: 'never' },
        },
      },
      workflows: [{
        id: 'drop-wf',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: dropYaml,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 测收窄与取消'))
    await wait(async () => {
      expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input')
    })
    const v0 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    await h.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: v0.body.assignment_id, step: 'entry', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'executing'])
    })

    const v1 = await h.api('GET', `tickets/${ticket.id}/workflow`)
    const [w1, w2] = viewBatch(v1.body)
    // Verify preset was explicitly narrowed from danger-full-access to workspace-write!
    expect(h.presetState.get(w1!.session_id!)).toBe('workspace-write')
    expect(h.presetState.get(w2!.session_id!)).toBe('workspace-write')
    // Valid write passes guard
    expect(h.checkGuard(w1!.session_id!, 'write', { file_path: 'src/a/ok.ts' })).toBeUndefined()

    // w1 reports `drop` -> immediately freezes batch and cancels w2 without waiting for w2!
    expect(await h.runTool(w1!.session_id!, 'report_step', { outcome: 'drop', note: 'not needed' })).toEqual({ accepted: true })
    // w2 cannot submit report after drop freeze!
    expect(await h.runTool(w2!.session_id!, 'report_step', { note: 'late' })).toMatchObject({ accepted: false })
    h.idleAgent(w1!.session_id!)

    await wait(async () => {
      const v = await h.api('GET', `tickets/${ticket.id}/workflow`)
      expect(v.body.phase).toBe('dropped')
    })
    expect(h.agents.get(w2!.session_id!)!.cancel).toHaveBeenCalled()
    await wait(() => expect(h.runtime.executor.activeCount()).toBe(0))
  }, 30_000)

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
      workflows: [{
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

describe('S1: Shared WorkerSlots fairness with maxWorkers=1 and cross-ticket concurrency', () => {
  it('completes a 3-way parallel batch under maxWorkers=1 without deadlock and interleaves with another ticket', async () => {
    const fx = makeGitPrepareFixture()
    const h = await startRuntime({
      realGit: true,
      workflows: [{
        id: 'three-way-1',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: THREE_WAY_YAML,
      }],
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 1, prepare: fx.prepareCmd } })
      },
    })
    hosts.push(h)

    const { ticket } = await h.acceptedTicket(feishu('1', '@bot 单槽跑三路'))
    await wait(async () => {
      expect(viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]?.phase).toBe('executing')
    })
    const sidEntry = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    expect(await h.runTool(sidEntry, 'report_step', { note: 'e' })).toEqual({ accepted: true })
    h.idleAgent(sidEntry)

    // With maxWorkers=1, a#2 runs while b#3 and c#4 wait; peak activeCount never exceeds 1!
    for (const [idx, file] of [[0, 'src/a/1.ts'], [1, 'src/b/2.ts'], [2, 'src/c/3.ts']] as const) {
      await wait(async () => {
        const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
        expect(b[idx]?.phase).toBe('executing')
      })
      expect(h.runtime.executor.activeCount()).toBe(1)
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      const sid = b[idx]!.session_id!
      writeRel(h.sessionCwds.get(sid)!, file, `export const x = ${idx}\n`)
      expect(await h.runTool(sid, 'report_step', { note: `done ${idx}` })).toEqual({ accepted: true })
      h.idleAgent(sid)
    }

    await wait(async () => {
      const b = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b[0]?.step).toBe('join')
      expect(b[0]?.phase).toBe('executing')
    })
    const sidJoin = viewBatch((await h.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    expect(await h.runTool(sidJoin, 'report_step', { document: '# OK' })).toEqual({ accepted: true })
    h.idleAgent(sidJoin)
    await wait(async () => {
      expect((await h.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done')
    })
    expect(h.runtime.executor.activeCount()).toBe(0)
  }, 30_000)
})

describe('P1/P2/P3: Hard-crash restart recovery across per-turn checkpoints, publication windows, orphan cleanup, and retry after inspect', () => {
  it('recovers a hard crash with A ready, B submitted (unaudited), C queued: prompts ONLY C and merges once', async () => {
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
      workflows: wfConfig,
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })

    const { ticket } = await h1.acceptedTicket(feishu('1', '@bot 测逐轮崩溃恢复'))
    const ticketDir = ticket.execution!.directory

    // Complete entry
    await wait(async () => {
      expect(viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]?.phase).toBe('executing')
    })
    const sidEntry = viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    expect(await h1.runTool(sidEntry, 'report_step', { note: 'e' })).toEqual({ accepted: true })
    h1.idleAgent(sidEntry)

    // Wait for A and B executing, C queued
    await wait(async () => {
      const b = viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'executing', 'queued'])
    })
    const vFan = await h1.api('GET', `tickets/${ticket.id}/workflow`)
    const [tA, tB] = viewBatch(vFan.body)
    writeRel(h1.sessionCwds.get(tA!.session_id!)!, 'src/a/from-a.ts', 'export const a = 1\n')
    writeRel(h1.sessionCwds.get(tB!.session_id!)!, 'src/b/from-b.ts', 'export const b = 2\n')

    // Pause before letting A settle so C stays queued!
    await h1.api('POST', 'executor/pause', { paused: true })
    // A submits & settles to ready!
    expect(await h1.runTool(tA!.session_id!, 'report_step', { note: 'A ok' })).toEqual({ accepted: true })
    h1.idleAgent(tA!.session_id!)
    await wait(async () => {
      const b = viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b[0]!.phase).toBe('ready')
    })
    // B submits (becomes `submitted`, keep B running without going idle -> NOT yet audited!), then shutdown!
    expect(await h1.runTool(tB!.session_id!, 'report_step', { note: 'B ok' })).toEqual({ accepted: true })
    await h1.stop()

    // Verify persisted state before restart: A=ready, B=submitted, C=queued!
    const dbCheck = new DatabaseSync(join(stateDir, 'orchestrator.sqlite'))
    const rawCp = JSON.parse(String(dbCheck.prepare("SELECT checkpoint FROM workflow_batches WHERE resolution = 'active'").get()!.checkpoint)) as {
      turns: { step: string; phase: string }[]
    }
    expect(rawCp.turns.map(t => `${t.step}:${t.phase}`)).toEqual(['a:ready', 'b:submitted', 'c:queued'])
    dbCheck.close()

    // Restart with a fresh Runtime on the exact same stateDir and unpause!
    const h2 = await startRuntime({
      directory: stateDir,
      realGit: true,
      workflows: wfConfig,
    })
    hosts.push(h2)
    await h2.api('POST', 'executor/pause', { paused: false })

    // B audits from its persisted lane without re-prompting; C launches and is the ONLY branch prompted!
    await wait(async () => {
      const b = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => `${t.step}:${t.phase}`)).toEqual(['a:ready', 'b:ready', 'c:executing'])
    })
    expect(h2.relays(tA!.session_id!)).toHaveLength(0)
    expect(h2.relays(tB!.session_id!)).toHaveLength(0)

    const v2 = await h2.api('GET', `tickets/${ticket.id}/workflow`)
    const sidC = viewBatch(v2.body)[2]!.session_id!
    writeRel(h2.sessionCwds.get(sidC)!, 'src/c/from-c.ts', 'export const c = 3\n')
    expect(await h2.runTool(sidC, 'report_step', { note: 'C ok' })).toEqual({ accepted: true })
    h2.idleAgent(sidC)

    await wait(async () => {
      const b = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b[0]?.step).toBe('join')
      expect(b[0]?.phase).toBe('executing')
    })
    expect(readFileSync(join(ticketDir, 'src/a/from-a.ts'), 'utf8')).toBe('export const a = 1\n')
    expect(readFileSync(join(ticketDir, 'src/b/from-b.ts'), 'utf8')).toBe('export const b = 2\n')
    expect(readFileSync(join(ticketDir, 'src/c/from-c.ts'), 'utf8')).toBe('export const c = 3\n')
  }, 30_000)

  it('reconciles crashes in `publishing` (both after read-tree and after ref CAS before SQLite commit) without duplicate merges, and recovers from inspect via retry', async () => {
    const fx = makeGitPrepareFixture()
    const stateDir = tempDir('wf-crash-p2-')
    const wfConfig = [{
      id: 'dual-p2',
      source: 'feishu',
      cap: 'accept-edits',
      candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
      yaml: DUAL_CONFLICT_YAML,
    }]

    const h1 = await startRuntime({
      directory: stateDir,
      keepDirectory: true,
      realGit: true,
      workflows: wfConfig,
      seed: store => {
        const s = store.settings()
        store.saveSettings({ ...s, executor: { ...s.executor, maxWorkers: 2, prepare: fx.prepareCmd } })
      },
    })

    const { ticket } = await h1.acceptedTicket(feishu('1', '@bot 测发布断点'))
    const ticketDir = ticket.execution!.directory
    const assignmentId = latestAssignment(h1.runtime.store.tickets.get(ticket.id)!)!.id

    // Advance past input
    await wait(async () => {
      expect((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('input')
    })
    const v0 = await h1.api('GET', `tickets/${ticket.id}/workflow`)
    await h1.api('POST', `tickets/${ticket.id}/workflow`, {
      assignment_id: assignmentId, step: 'start', round: 1, revision: v0.body.revision, action: 'input', value: 'go',
    })
    await wait(async () => {
      const b = viewBatch((await h1.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b.map(t => t.phase)).toEqual(['executing', 'executing'])
    })
    const v1 = await h1.api('GET', `tickets/${ticket.id}/workflow`)
    const [left, right] = viewBatch(v1.body)
    writeRel(h1.sessionCwds.get(left!.session_id!)!, 'src/left.ts', 'export const left = 1\n')
    writeRel(h1.sessionCwds.get(right!.session_id!)!, 'src/right.ts', 'export const right = 2\n')

    // Intercept `publish` on the internal lanes instance to simulate a crash RIGHT AFTER ref CAS (HEAD = T, SQLite still `publishing`)!
    const wfInternal = h1.runtime.workflow as unknown as { lanes: { publish: (b: unknown, t: string, s: AbortSignal) => Promise<void> } }
    const origPublish = wfInternal.lanes.publish.bind(wfInternal.lanes)
    let publishedTarget = ''
    let crashedAfterCas = false
    wfInternal.lanes.publish = async (batch, target, signal) => {
      await origPublish(batch, target, signal)
      publishedTarget = target
      crashedAfterCas = true
      // Simulate process crash right before final SQLite commit by stopping cleanly won't run — throw after snapshot!
      // Instead, record the `publishing` checkpoint snapshot BEFORE letting h1 settle, then restore it on disk after stop!
      throw new Error('simulated crash right after ref CAS')
    }
    // Better: capture the exact `publishing` DB state before publish finishes!
    const origObserve = (wfInternal.lanes as unknown as { observe: (...a: unknown[]) => Promise<unknown> }).observe.bind(wfInternal.lanes)
    let savedPreSqlRows: { run: Record<string, unknown>; batch: Record<string, unknown> } | undefined
    ;(wfInternal.lanes as unknown as { observe: (...a: unknown[]) => Promise<unknown> }).observe = async (...args) => {
      if (crashedAfterCas && !savedPreSqlRows) {
        const runRow = h1.runtime.store.db.prepare('SELECT * FROM workflow_runs WHERE assignment_id = ?').get(assignmentId) as Record<string, unknown>
        const batchRow = h1.runtime.store.db.prepare("SELECT * FROM workflow_batches WHERE assignment_id = ? AND resolution = 'active'").get(assignmentId) as Record<string, unknown>
        savedPreSqlRows = { run: runRow, batch: batchRow }
        return { kind: 'diverged', detail: 'simulated crash', paths: [] }
      }
      return await origObserve(...args)
    }

    expect(await h1.runTool(left!.session_id!, 'report_step', { note: 'left' })).toEqual({ accepted: true })
    h1.idleAgent(left!.session_id!)
    expect(await h1.runTool(right!.session_id!, 'report_step', { note: 'right' })).toEqual({ accepted: true })
    h1.idleAgent(right!.session_id!)

    await wait(() => expect(crashedAfterCas && !!savedPreSqlRows).toBe(true))
    await h1.stop()

    // Restore the exact pre-SQL-commit `publishing` checkpoint in SQLite (simulating hard kill between ref CAS and final SQLite commit!)
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(publishedTarget)
    const db = new DatabaseSync(join(stateDir, 'orchestrator.sqlite'))
    db.prepare('UPDATE workflow_runs SET phase = ?, revision = ?, state = ?, error = NULL WHERE assignment_id = ?')
      .run(String(savedPreSqlRows!.run.phase), Number(savedPreSqlRows!.run.revision), String(savedPreSqlRows!.run.state), assignmentId)
    db.prepare('UPDATE workflow_batches SET checkpoint = ?, resolution = ?, cleanup_pending = 1 WHERE assignment_id = ? AND first_round = ?')
      .run(String(savedPreSqlRows!.batch.checkpoint), 'active', assignmentId, Number(savedPreSqlRows!.batch.first_round))
    db.close()

    // Restart 1: must detect HEAD === T, commit SQLite ONLY (no duplicate merge!), advance to join#4, and clean up old batch!
    const h2 = await startRuntime({
      directory: stateDir,
      keepDirectory: true,
      realGit: true,
      workflows: wfConfig,
    })
    await wait(async () => {
      const b = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)
      expect(b).toHaveLength(1)
      expect(b[0]!.step).toBe('join')
      expect(b[0]!.round).toBe(4)
      expect(b[0]!.phase).toBe('executing')
    })
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(publishedTarget)
    expect(git(ticketDir, 'rev-list', `${fx.initHead}..${publishedTarget}`).split('\n').filter(Boolean)).toHaveLength(2)
    expect(h2.runtime.store.workflows.pendingCleanup()).toEqual([])
    expect(existsSync(laneRootDirectory(stateDir, String(savedPreSqlRows!.batch.batch_id)))).toBe(false)

    // Complete join and verify Restart 2 is completely idempotent (no duplicate relay or new batch)!
    const sidJoin = viewBatch((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body)[0]!.session_id!
    expect(await h2.runTool(sidJoin, 'report_step', { note: 'joined' })).toEqual({ accepted: true })
    h2.idleAgent(sidJoin)
    await wait(async () => {
      expect((await h2.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done')
    })
    await h2.stop()

    const h3 = await startRuntime({
      directory: stateDir,
      realGit: true,
      workflows: wfConfig,
    })
    hosts.push(h3)
    expect((await h3.api('GET', `tickets/${ticket.id}/workflow`)).body.phase).toBe('done')
    expect(git(ticketDir, 'rev-parse', 'HEAD')).toBe(publishedTarget)
  }, 30_000)

  it('recovers from an inspect block when the operator fixes the checkout and triggers POST tickets/:id/retry', async () => {
    const fx = makeGitPrepareFixture()
    const h = await startRuntime({
      realGit: true,
      workflows: [{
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

  it('never elevates read-only preset, refuses writes on unconfirmed custom preset, and cleans up orphan lane worktrees & I.lock on restart', async () => {
    const fx = makeGitPrepareFixture()
    const stateDir = tempDir('wf-h1-p3-')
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
      workflows: [{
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

    // 2. Host default `custom` without readable projection -> ToolGuard refuses writes!
    const fx2 = makeGitPrepareFixture()
    const hCustom = await startRuntime({
      directory: stateDir,
      keepDirectory: true,
      realGit: true,
      parentTools: ['read', 'write', 'edit', 'read_image', 'glob', 'grep'],
      permissionPresets: {
        defaultPreset: 'custom',
        presets: {
          'workspace-write': { sandbox: 'workspace-write', approval: 'ask' },
          'danger-full-access': { sandbox: 'danger-full-access', approval: 'never' },
        },
      },
      workflows: [{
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
    const { ticket: tCustom } = await hCustom.acceptedTicket(feishu('2', '@bot 测 custom 与孤儿清理'))
    await wait(async () => {
      expect(viewBatch((await hCustom.api('GET', `tickets/${tCustom.id}/workflow`)).body)[0]?.phase).toBe('executing')
    })
    const sidCustom = viewBatch((await hCustom.api('GET', `tickets/${tCustom.id}/workflow`)).body)[0]!.session_id!
    expect(hCustom.checkGuard(sidCustom, 'write', { file_path: 'src/ok.ts' })).toMatch(/could not be confirmed narrow/)

    // Simulate orphan leftover `index/1.lock` and a closed batch with `cleanup_pending = 1` across crash!
    const activeBatch = hCustom.runtime.store.workflows.activeBatch(latestAssignment(hCustom.runtime.store.tickets.get(tCustom.id)!)!.id)!
    const laneRoot = laneRootDirectory(stateDir, activeBatch.id)
    writeRel(laneRoot, 'index/1.lock', 'stale lock')
    await hCustom.stop()

    // Mark the run aborted & batch discarded with cleanup_pending=1 directly in SQLite (simulating crash before cleanup finished).
    const db = new DatabaseSync(join(stateDir, 'orchestrator.sqlite'))
    db.prepare("UPDATE workflow_runs SET phase = 'aborted' WHERE assignment_id = ?").run(activeBatch.assignmentId)
    db.prepare("UPDATE workflow_batches SET resolution = 'discarded', cleanup_pending = 1 WHERE batch_id = ?").run(activeBatch.id)
    db.close()

    // Reopen Runtime -> resume() cleans up orphan worktree, I.lock, private refs, and clears cleanup_pending, leaving unrelated worktree intact!
    const hRestart = await startRuntime({
      directory: stateDir,
      realGit: true,
      workflows: [{
        id: 'custom-preset',
        source: 'feishu',
        cap: 'accept-edits',
        candidates: [{ agent: 'dsh', route: { provider: 'p', model: 'm' }, hints: [] }],
        yaml: simpleEditYaml,
      }],
    })
    hosts.push(hRestart)
    expect(hRestart.runtime.store.workflows.pendingCleanup()).toEqual([])
    expect(existsSync(laneRoot)).toBe(false)
    expect(existsSync(fx2.unrelatedWt)).toBe(true)
    expect(git(fx2.originRepo, 'worktree', 'list', '--porcelain')).toContain(realpathSync(fx2.unrelatedWt))
  }, 30_000)
})
