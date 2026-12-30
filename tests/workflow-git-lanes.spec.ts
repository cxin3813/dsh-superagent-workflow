/** Real-Git integration tests for `src/executor/workflow/git-lanes.ts` (G1, G2, G3, observe, and cleanup). */
import { randomUUID } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import type { SubprocessRuntime } from '@deepseek-ai/dsh-subprocess'
import {
  LaneError,
  batchRefPrefix,
  gitLanes,
  laneDirectory,
  laneRootDirectory,
  matchesAllowedPath,
  recoveryRefName,
  resolveGuardedWritePath,
  targetRefName,
  turnRefName,
  verifyTurnRefAudit,
  type LaneBatch,
  type LaneHost,
} from '../src/executor/workflow/git-lanes.ts'
import type { BatchRecord } from '../src/executor/workflow/contracts.ts'
import { gitEnv } from './fixtures/git.ts'
import { realSubprocessSpawn } from './fixtures/host.ts'

const cleanupDirs: string[] = []
function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  cleanupDirs.push(dir)
  return dir
}
afterEach(() => {
  while (cleanupDirs.length) rmSync(cleanupDirs.pop()!, { recursive: true, force: true })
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

function createRepoFixture() {
  const root = tempDir('git-lanes-fixture-')
  const originRepo = join(root, 'origin')
  const ticketWorktree = join(root, 'ticket-wt')
  const unrelatedWorktree = join(root, 'unrelated-wt')
  const stateDir = join(root, 'state')
  mkdirSync(originRepo, { recursive: true })
  mkdirSync(stateDir, { recursive: true })

  git(originRepo, 'init', '-b', 'main')
  writeRel(originRepo, 'README.md', 'hello\n')
  writeRel(originRepo, 'src/index.ts', 'export const a = 1\nexport const b = 2\nexport const c = 3\n')
  writeRel(originRepo, 'docs/guide.md', '# Guide\n')
  writeRel(originRepo, '.gitignore', '*.ignored\nignored-dir/\n')
  git(originRepo, 'add', '-A')
  git(originRepo, 'commit', '-m', 'initial')

  git(originRepo, 'worktree', 'add', '-b', 'ticket/feature-1', ticketWorktree, 'main')
  git(originRepo, 'worktree', 'add', '-b', 'other/keep-me', unrelatedWorktree, 'main')

  const subprocess: SubprocessRuntime = {
    spawn: (spec: Parameters<typeof realSubprocessSpawn>[0]) => realSubprocessSpawn(spec) as never,
  } as unknown as SubprocessRuntime

  const makeHost = (overrides: Partial<LaneHost> = {}): LaneHost => ({
    stateDir,
    subprocess,
    gitIdentity: () => ({ login: 'agent-bot', noreply: '7+agent-bot@users.noreply.github.com' }),
    ...overrides,
  })

  return { root, originRepo, ticketWorktree, unrelatedWorktree, stateDir, subprocess, makeHost }
}

describe('G1: matchesAllowedPath & resolveGuardedWritePath matrix', () => {
  it('enforces literal prefix, single-segment *, zero/multi-segment **, unicode ?, literal brackets, dotfiles, and special filenames', () => {
    // Literal directory prefix vs sibling prefix
    expect(matchesAllowedPath('docs', ['docs'])).toBe(true)
    expect(matchesAllowedPath('docs/a.md', ['docs'])).toBe(true)
    expect(matchesAllowedPath('docs/sub/b.md', ['docs'])).toBe(true)
    expect(matchesAllowedPath('docs2/a.md', ['docs'])).toBe(false)

    // Single * never crosses /
    expect(matchesAllowedPath('src/a.ts', ['src/*.ts'])).toBe(true)
    expect(matchesAllowedPath('src/sub/a.ts', ['src/*.ts'])).toBe(false)

    // ** matches 0, 1, or N segments
    expect(matchesAllowedPath('src/a.ts', ['src/**/*.ts'])).toBe(true)
    expect(matchesAllowedPath('src/sub/a.ts', ['src/**/*.ts'])).toBe(true)
    expect(matchesAllowedPath('src/a/b/c/d.ts', ['src/**/*.ts'])).toBe(true)
    expect(matchesAllowedPath('src/a.js', ['src/**/*.ts'])).toBe(false)

    // ? matches one Unicode codepoint (including CJK and astral emoji)
    expect(matchesAllowedPath('a中c.txt', ['a?c.txt'])).toBe(true)
    expect(matchesAllowedPath('a😀c.txt', ['a?c.txt'])).toBe(true)
    expect(matchesAllowedPath('ac.txt', ['a?c.txt'])).toBe(false)
    expect(matchesAllowedPath('a/c.txt', ['a?c.txt'])).toBe(false)

    // Square brackets are literal, never character classes
    expect(matchesAllowedPath('[a].txt', ['[a].txt'])).toBe(true)
    expect(matchesAllowedPath('a.txt', ['[a].txt'])).toBe(false)

    // Dotfiles, Chinese, spaces, tabs, and newlines (no trimming!)
    expect(matchesAllowedPath('.github/workflows/ci.yml', ['.github/**'])).toBe(true)
    expect(matchesAllowedPath('.env', ['*'])).toBe(true)
    expect(matchesAllowedPath('中文/带 空格.ts', ['中文/*.ts'])).toBe(true)
    expect(matchesAllowedPath('dir/a\nb.txt', ['dir/*'])).toBe(true)
    expect(matchesAllowedPath('dir/a\tb.txt', ['dir/*'])).toBe(true)
    expect(matchesAllowedPath('docs/a.md ', ['docs/a.md'])).toBe(false)

    // Case-sensitive
    expect(matchesAllowedPath('Docs/a.md', ['docs'])).toBe(false)

    // Always rejects unsafe paths & .git metadata
    expect(matchesAllowedPath('/etc/passwd', ['**'])).toBe(false)
    expect(matchesAllowedPath('../escape.ts', ['**'])).toBe(false)
    expect(matchesAllowedPath('src/../escape.ts', ['**'])).toBe(false)
    expect(matchesAllowedPath('src\\a.ts', ['**'])).toBe(false)
    expect(matchesAllowedPath('.git/config', ['**'])).toBe(false)
    expect(matchesAllowedPath('sub/.git/HEAD', ['**'])).toBe(false)
  })

  it('guards live tool writes against workspace escape, live/dangling symlink traversal (M5), .git/.GIT, and allowed_paths', () => {
    const dir = tempDir('guard-path-')
    const outside = tempDir('guard-outside-')
    mkdirSync(join(dir, 'src'), { recursive: true })
    symlinkSync(outside, join(dir, 'src', 'escape-link'))
    symlinkSync(join(outside, 'does-not-exist.ts'), join(dir, 'src', 'dangling-outside.ts'))
    symlinkSync('./missing-inside.ts', join(dir, 'src', 'dangling-inside.ts'))

    expect(resolveGuardedWritePath(dir, 'src/ok.ts', ['src/**'])).toEqual({ ok: true, relPath: 'src/ok.ts' })
    expect(resolveGuardedWritePath(dir, join(dir, 'src/ok.ts'), ['src/**'])).toEqual({ ok: true, relPath: 'src/ok.ts' })
    expect(resolveGuardedWritePath(dir, 'docs/nope.md', ['src/**']).ok).toBe(false)
    expect(resolveGuardedWritePath(dir, '../outside.ts', ['**']).ok).toBe(false)
    expect(resolveGuardedWritePath(dir, '.git/HEAD', ['**']).ok).toBe(false)
    expect(resolveGuardedWritePath(dir, '.GIT/config', ['**']).ok).toBe(false)
    expect(resolveGuardedWritePath(dir, 'src/escape-link/pwn.ts', ['src/**']).ok).toBe(false)
    expect(resolveGuardedWritePath(dir, 'src/dangling-outside.ts', ['src/**']).ok).toBe(false)
    expect(resolveGuardedWritePath(dir, 'src/dangling-inside.ts', ['src/**']).ok).toBe(false)
  })
})

describe('G1/G2: Real-Git baseline, lane creation, temporary-index audit, and safety failures', () => {
  it('audits unstaged, staged, deleted, renamed, in-lane committed, ignored-trick, nested-gitlink, and symlink-escape changes', async () => {
    const fx = createRepoFixture()
    const lanes = gitLanes(fx.makeHost())
    const sig = AbortSignal.timeout(30_000)
    const origin = await lanes.baseline(fx.ticketWorktree, sig)
    expect(origin.ref).toBe('refs/heads/ticket/feature-1')
    expect(origin.root).toBe(realpathSync(fx.ticketWorktree))

    // 1. Valid unstaged + staged + deleted + renamed inside allowed_paths
    const batch1: LaneBatch = { assignmentId: 'a1', firstRound: 1, id: randomUUID(), origin }
    const lane1 = await lanes.create(batch1, { step: 's1', round: 1 }, sig)
    writeRel(lane1, 'src/new.ts', 'export const n = 1\n')
    writeRel(lane1, 'src/中文 空格.ts', 'export const z = 2\n')
    git(lane1, 'add', 'src/new.ts')
    // Commit inside lane should still be audited as single-parent snapshot from B!
    git(lane1, 'commit', '-m', 'model self-commit')
    writeRel(lane1, 'src/index.ts', 'export const a = 10\nexport const b = 2\nexport const c = 3\n')
    const audit1 = await lanes.seal(batch1, { step: 's1', round: 1 }, ['src/**'], sig)
    expect(audit1.kind).toBe('commit')
    if (audit1.kind === 'commit') {
      expect(audit1.paths).toEqual(['src/index.ts', 'src/new.ts', 'src/中文 空格.ts'])
      await verifyTurnRefAudit(fx.makeHost(), batch1, { step: 's1', round: 1 }, audit1.oid, audit1.paths, ['src/**'], sig)
    }
    // Real ticket worktree is still untouched at baseline!
    expect(git(fx.ticketWorktree, 'rev-parse', 'HEAD')).toBe(origin.base)
    expect(existsSync(join(fx.ticketWorktree, 'src/new.ts'))).toBe(false)

    // 2. Rename across allowed boundary (old path outside allowed, new path inside allowed) -> blocked!
    const lane2 = await lanes.create(batch1, { step: 's2', round: 2 }, sig)
    git(lane2, 'mv', 'docs/guide.md', 'src/moved.md')
    await expect(lanes.seal(batch1, { step: 's2', round: 2 }, ['src/**'], sig)).rejects.toThrow(LaneError)
    // Verify no private ref was created for failed round 2
    expect(() => git(fx.ticketWorktree, 'rev-parse', '--verify', turnRefName(batch1.id, 2))).toThrow()

    // 3. New ignored file outside allowed_paths (cannot hide violations via .gitignore!) -> blocked!
    const lane3 = await lanes.create(batch1, { step: 's3', round: 3 }, sig)
    writeRel(lane3, 'secret.ignored', 'hidden\n')
    await expect(lanes.seal(batch1, { step: 's3', round: 3 }, ['src/**'], sig)).rejects.toMatchObject({
      kind: 'paths',
      paths: expect.arrayContaining(['secret.ignored']),
    })

    // 4. Nested git repo (160000 gitlink detected via --raw -z!) -> blocked!
    const lane4 = await lanes.create(batch1, { step: 's4', round: 4 }, sig)
    const nested = join(lane4, 'src/subrepo')
    mkdirSync(nested, { recursive: true })
    git(nested, 'init', '-b', 'main')
    writeRel(nested, 'a.txt', 'hi\n')
    git(nested, 'add', 'a.txt')
    git(nested, 'commit', '-m', 'nested')
    await expect(lanes.seal(batch1, { step: 's4', round: 4 }, ['src/**'], sig)).rejects.toMatchObject({ kind: 'paths' })

    // 5. Escaping symlink (120000 detected via --raw -z!) -> blocked!
    const lane5 = await lanes.create(batch1, { step: 's5', round: 5 }, sig)
    symlinkSync('/etc/passwd', join(lane5, 'src/leak'))
    await expect(lanes.seal(batch1, { step: 's5', round: 5 }, ['src/**'], sig)).rejects.toMatchObject({ kind: 'paths' })

    // 6. Empty diff produces explicit `empty` audit without creating commit/ref
    const lane6 = await lanes.create(batch1, { step: 's6', round: 6 }, sig)
    writeRel(lane6, 'src/tmp.ts', 'temp')
    rmSync(join(lane6, 'src/tmp.ts'))
    expect(await lanes.seal(batch1, { step: 's6', round: 6 }, ['src/**'], sig)).toEqual({ kind: 'empty' })

    // Cleanup removes all batch worktrees/refs/owner while keeping unrelated worktree intact!
    const closed: BatchRecord = {
      assignmentId: batch1.assignmentId,
      firstRound: batch1.firstRound,
      id: batch1.id,
      checkpoint: {
        version: 1,
        turns: [1, 2, 3, 4, 5, 6].map(r => ({ step: `s${r}`, round: r, phase: 'ready' as const, audit: null })),
        git: { kind: 'open', origin },
        dropRound: null,
        delivery: null,
      },
      resolution: 'discarded',
      cleanupPending: true,
    }
    await lanes.cleanup(closed, fx.ticketWorktree, sig)
    // Idempotent second cleanup
    await lanes.cleanup(closed, fx.ticketWorktree, sig)
    expect(existsSync(laneRootDirectory(fx.stateDir, batch1.id))).toBe(false)
    expect(existsSync(fx.unrelatedWorktree)).toBe(true)
    expect(git(fx.originRepo, 'worktree', 'list', '--porcelain')).toContain(realpathSync(fx.unrelatedWorktree))
    expect(git(fx.originRepo, 'for-each-ref', `refs/dsh-superagent/workflow/${batch1.id}`)).toBe('')
  }, 30_000)

  it('rejects non-Git dir, unborn HEAD, parent repo subdir, dirty workspace, output cap overflow, and ignored-file publish collision', async () => {
    const fx = createRepoFixture()
    const lanes = gitLanes(fx.makeHost())
    const sig = AbortSignal.timeout(30_000)

    // Non-Git directory
    await expect(lanes.baseline(tempDir('not-git-'), sig)).rejects.toMatchObject({ kind: 'baseline' })

    // Unborn HEAD (git init with no commits)
    const unborn = tempDir('unborn-git-')
    git(unborn, 'init', '-b', 'main')
    await expect(lanes.baseline(unborn, sig)).rejects.toMatchObject({ kind: 'baseline' })

    // Subdirectory of a parent Git repo (not repo root!)
    await expect(lanes.baseline(join(fx.ticketWorktree, 'src'), sig)).rejects.toMatchObject({ kind: 'baseline' })

    // Dirty workspace -> blocked with dirty path, preserving user file!
    writeRel(fx.ticketWorktree, 'user-wip.txt', 'precious\n')
    await expect(lanes.baseline(fx.ticketWorktree, sig)).rejects.toMatchObject({
      kind: 'baseline',
      paths: ['user-wip.txt'],
    })
    expect(readFileSync(join(fx.ticketWorktree, 'user-wip.txt'), 'utf8')).toBe('precious\n')
    rmSync(join(fx.ticketWorktree, 'user-wip.txt'))

    // Output byte limit overflow
    const tinyLanes = gitLanes(fx.makeHost({ maxOutputBytes: 8 }))
    await expect(tinyLanes.baseline(fx.ticketWorktree, sig)).rejects.toMatchObject({ kind: 'git' })

    // Targeted ignored-file collision on publish (does not touch unrelated node_modules!)
    const origin = await lanes.baseline(fx.ticketWorktree, sig)
    const batch: LaneBatch = { assignmentId: 'a-col', firstRound: 1, id: randomUUID(), origin }
    const lane = await lanes.create(batch, { step: 's1', round: 1 }, sig)
    writeRel(lane, 'src/collide.ts', 'from lane\n')
    const audit = await lanes.seal(batch, { step: 's1', round: 1 }, undefined, sig)
    const target = await lanes.integrate(batch, [{ step: 's1', round: 1, audit }], sig)
    expect(target).toBeTruthy()
    // Simulate an ignored file colliding at `src/collide.ts` in ticket checkout (add to .git/info/exclude so status stays clean)
    writeFileSync(join(origin.commonDir, 'info', 'exclude'), 'src/collide.ts\n', 'utf8')
    writeRel(fx.ticketWorktree, 'src/collide.ts', 'existing ignored\n')
    await expect(lanes.publish(batch, target!, sig)).rejects.toMatchObject({
      kind: 'drift',
      paths: ['src/collide.ts'],
    })
    expect(readFileSync(join(fx.ticketWorktree, 'src/collide.ts'), 'utf8')).toBe('existing ignored\n')
  }, 30_000)
})

describe('G3 & Observe: Sequential trial integration, conflicts, identical/non-overlapping edits, detached publish, and staged_target', () => {
  it('detects same-line and delete/modify conflicts without touching ticket checkout, and merges identical/non-overlapping edits cleanly', async () => {
    const fx = createRepoFixture()
    const lanes = gitLanes(fx.makeHost())
    const sig = AbortSignal.timeout(30_000)
    const origin = await lanes.baseline(fx.ticketWorktree, sig)

    // 1. Same-line conflict on 2nd branch -> blocked, ticket still at B
    const b1: LaneBatch = { assignmentId: 'a-conf', firstRound: 1, id: randomUUID(), origin }
    const l1 = await lanes.create(b1, { step: 's1', round: 1 }, sig)
    const l2 = await lanes.create(b1, { step: 's2', round: 2 }, sig)
    writeRel(l1, 'src/index.ts', 'export const a = 111\nexport const b = 2\nexport const c = 3\n')
    writeRel(l2, 'src/index.ts', 'export const a = 222\nexport const b = 2\nexport const c = 3\n')
    const a1 = await lanes.seal(b1, { step: 's1', round: 1 }, undefined, sig)
    const a2 = await lanes.seal(b1, { step: 's2', round: 2 }, undefined, sig)
    await expect(lanes.integrate(b1, [
      { step: 's1', round: 1, audit: a1 },
      { step: 's2', round: 2, audit: a2 },
    ], sig)).rejects.toMatchObject({
      kind: 'conflict',
      paths: ['src/index.ts'],
      turn: { step: 's2', round: 2 },
    })
    expect(git(fx.ticketWorktree, 'rev-parse', 'HEAD')).toBe(origin.base)
    expect(git(fx.ticketWorktree, 'status', '--porcelain')).toBe('')
    expect(git(fx.ticketWorktree, 'diff', '--cached', '--name-only')).toBe('')
    expect(git(fx.ticketWorktree, 'worktree', 'list', '--porcelain')).not.toContain(join(laneRootDirectory(fx.stateDir, b1.id), 'integrate'))

    // 1b. 3rd branch conflicts with earlier merged branches (s1 + s2 merge cleanly, s3 conflicts with s1!)
    const b3c: LaneBatch = { assignmentId: 'a-conf3', firstRound: 1, id: randomUUID(), origin }
    const c1 = await lanes.create(b3c, { step: 's1', round: 1 }, sig)
    const c2 = await lanes.create(b3c, { step: 's2', round: 2 }, sig)
    const c3 = await lanes.create(b3c, { step: 's3', round: 3 }, sig)
    writeRel(c1, 'src/index.ts', 'export const a = 10\nexport const b = 2\nexport const c = 3\n')
    writeRel(c2, 'docs/guide.md', '# Updated Guide\n')
    writeRel(c3, 'src/index.ts', 'export const a = 99\nexport const b = 2\nexport const c = 3\n')
    const ca1 = await lanes.seal(b3c, { step: 's1', round: 1 }, undefined, sig)
    const ca2 = await lanes.seal(b3c, { step: 's2', round: 2 }, undefined, sig)
    const ca3 = await lanes.seal(b3c, { step: 's3', round: 3 }, undefined, sig)
    await expect(lanes.integrate(b3c, [
      { step: 's1', round: 1, audit: ca1 },
      { step: 's2', round: 2, audit: ca2 },
      { step: 's3', round: 3, audit: ca3 },
    ], sig)).rejects.toMatchObject({
      kind: 'conflict',
      paths: ['src/index.ts'],
      turn: { step: 's3', round: 3 },
    })
    expect(git(fx.ticketWorktree, 'rev-parse', 'HEAD')).toBe(origin.base)
    expect(git(fx.ticketWorktree, 'status', '--porcelain')).toBe('')

    // 2. Delete/modify conflict -> blocked
    const b2: LaneBatch = { assignmentId: 'a-del', firstRound: 1, id: randomUUID(), origin }
    const d1 = await lanes.create(b2, { step: 'del', round: 1 }, sig)
    const d2 = await lanes.create(b2, { step: 'mod', round: 2 }, sig)
    rmSync(join(d1, 'docs/guide.md'))
    writeRel(d2, 'docs/guide.md', '# Modified Guide\n')
    const da1 = await lanes.seal(b2, { step: 'del', round: 1 }, undefined, sig)
    const da2 = await lanes.seal(b2, { step: 'mod', round: 2 }, undefined, sig)
    await expect(lanes.integrate(b2, [
      { step: 'del', round: 1, audit: da1 },
      { step: 'mod', round: 2, audit: da2 },
    ], sig)).rejects.toMatchObject({
      kind: 'conflict',
      paths: ['docs/guide.md'],
    })

    // 3. Identical edits + non-overlapping edits on separate files -> merges cleanly in declaration order
    const b3: LaneBatch = { assignmentId: 'a-ok', firstRound: 1, id: randomUUID(), origin }
    const ok1 = await lanes.create(b3, { step: 'first', round: 1 }, sig)
    const ok2 = await lanes.create(b3, { step: 'dup', round: 2 }, sig)
    const ok3 = await lanes.create(b3, { step: 'third', round: 3 }, sig)
    writeRel(ok1, 'src/shared.ts', 'export const shared = true\n')
    writeRel(ok2, 'src/shared.ts', 'export const shared = true\n') // identical to ok1 -> skipped cleanly
    writeRel(ok3, 'docs/notes.md', '# Notes\n')
    const oka1 = await lanes.seal(b3, { step: 'first', round: 1 }, undefined, sig)
    const oka2 = await lanes.seal(b3, { step: 'dup', round: 2 }, undefined, sig)
    const oka3 = await lanes.seal(b3, { step: 'third', round: 3 }, undefined, sig)
    const target = await lanes.integrate(b3, [
      { step: 'first', round: 1, audit: oka1 },
      { step: 'dup', round: 2, audit: oka2 },
      { step: 'third', round: 3, audit: oka3 },
    ], sig)
    expect(target).toBeTruthy()
    expect(git(fx.ticketWorktree, 'rev-parse', targetRefName(b3.id))).toBe(target)

    // Verify observe() detects `base`, `staged_target`, and `target`, and publish completes CAS from `staged_target`!
    expect(await lanes.observe(b3, target!, sig)).toEqual({ kind: 'base' })
    git(fx.ticketWorktree, 'read-tree', '-m', '-u', origin.base, target!)
    expect(await lanes.observe(b3, target!, sig)).toEqual({ kind: 'staged_target' })
    await lanes.publish(b3, target!, sig)
    expect(await lanes.observe(b3, target!, sig)).toEqual({ kind: 'target' })
    expect(git(fx.ticketWorktree, 'rev-parse', 'HEAD')).toBe(target)
    expect(readFileSync(join(fx.ticketWorktree, 'src/shared.ts'), 'utf8')).toBe('export const shared = true\n')
    expect(readFileSync(join(fx.ticketWorktree, 'docs/notes.md'), 'utf8')).toBe('# Notes\n')
    // Commit parent chain has 2 commits (first, third; identical dup skipped): B -> c1 -> target
    const revList = git(fx.ticketWorktree, 'rev-list', `${origin.base}..${target!}`).split('\n').filter(Boolean)
    expect(revList).toHaveLength(2)

    // M4: Re-running `integrate()` when `targetRefName` already exists (crash between update-ref target and SQLite `prepared`)
    // reuses the matching target OID by chain verification instead of failing with an owner error!
    const reIntegrated = await lanes.integrate(b3, [
      { step: 'first', round: 1, audit: oka1 },
      { step: 'dup', round: 2, audit: oka2 },
      { step: 'third', round: 3, audit: oka3 },
    ], sig)
    expect(reIntegrated).toBe(target)

    // Tampered target ref pointing to an unrelated commit still fails with `owner` error!
    git(fx.ticketWorktree, 'update-ref', targetRefName(b3.id), origin.base)
    await expect(lanes.integrate(b3, [
      { step: 'first', round: 1, audit: oka1 },
      { step: 'dup', round: 2, audit: oka2 },
      { step: 'third', round: 3, audit: oka3 },
    ], sig)).rejects.toMatchObject({ kind: 'owner' })
    git(fx.ticketWorktree, 'update-ref', targetRefName(b3.id), target!)

    // Full cleanup verification: worktree list, commonDir/worktrees/* admin entries, private refs, and idempotency
    const b3Record: BatchRecord = {
      assignmentId: b3.assignmentId,
      firstRound: b3.firstRound,
      id: b3.id,
      resolution: 'applied',
      cleanupPending: true,
      checkpoint: {
        version: 1,
        turns: [
          { step: 'first', round: 1, phase: 'ready', audit: oka1 },
          { step: 'dup', round: 2, phase: 'ready', audit: oka2 },
          { step: 'third', round: 3, phase: 'ready', audit: oka3 },
        ],
        git: { kind: 'prepared', origin, target: target! },
        dropRound: null,
        delivery: null,
      },
    }
    await lanes.cleanup(b3Record, fx.ticketWorktree, sig)
    expect(existsSync(laneRootDirectory(fx.stateDir, b3.id))).toBe(false)
    expect(git(fx.ticketWorktree, 'worktree', 'list', '--porcelain')).not.toContain(b3.id)
    expect(git(fx.ticketWorktree, 'for-each-ref', batchRefPrefix(b3.id).slice(0, -1))).toBe('')
    expect(git(fx.ticketWorktree, 'worktree', 'list', '--porcelain')).toContain(realpathSync(fx.unrelatedWorktree))
    // Second cleanup call is idempotent
    await lanes.cleanup(b3Record, fx.ticketWorktree, sig)
  }, 30_000)

  it('rejects symlink replacement on lane removal (M6) and throws on ref CAS mismatch during cleanup (M7)', async () => {
    const fx = createRepoFixture()
    const lanes = gitLanes(fx.makeHost())
    const sig = AbortSignal.timeout(30_000)
    const origin = await lanes.baseline(fx.ticketWorktree, sig)

    // M6: Replace r-1 with a symlink pointing to an external directory -> removeTurn MUST throw owner error without touching external dir!
    const batch: LaneBatch = { assignmentId: 'a-m6', firstRound: 1, id: randomUUID(), origin }
    const lane1 = await lanes.create(batch, { step: 's1', round: 1 }, sig)
    await lanes.removeTurn(batch, { step: 's1', round: 1 }, sig)
    const victimDir = tempDir('m6-victim-')
    writeFileSync(join(victimDir, 'precious.txt'), 'do-not-delete')
    symlinkSync(victimDir, lane1)
    await expect(lanes.removeTurn(batch, { step: 's1', round: 1 }, sig)).rejects.toMatchObject({ kind: 'owner' })
    expect(readFileSync(join(victimDir, 'precious.txt'), 'utf8')).toBe('do-not-delete')
    rmSync(lane1)

    // M7: Tampered private ref OID causes cleanup() to throw instead of silently swallowing failure!
    const b7: LaneBatch = { assignmentId: 'a-m7', firstRound: 1, id: randomUUID(), origin }
    const l7 = await lanes.create(b7, { step: 's1', round: 1 }, sig)
    writeRel(l7, 'src/m7.ts', 'export const m7 = 1\n')
    const a7 = await lanes.seal(b7, { step: 's1', round: 1 }, ['src/**'], sig)
    expect(a7.kind).toBe('commit')
    const preserved = await lanes.preserveRecoveryRefs!(b7, [{ step: 's1', round: 1, audit: a7 }], sig)
    expect(preserved).toHaveLength(1)
    expect(git(fx.ticketWorktree, 'rev-parse', recoveryRefName(b7.id, 1))).toBe(a7.kind === 'commit' ? a7.oid : '')
    // Overwrite turn ref with origin.base so checkpoint OID CAS fails!
    git(fx.ticketWorktree, 'update-ref', turnRefName(b7.id, 1), origin.base)
    await expect(lanes.cleanup({
      assignmentId: b7.assignmentId,
      firstRound: b7.firstRound,
      id: b7.id,
      resolution: 'discarded',
      cleanupPending: true,
      checkpoint: {
        version: 1,
        turns: [{ step: 's1', round: 1, phase: 'ready', audit: a7 }],
        git: { kind: 'open', origin },
        dropRound: null,
        delivery: null,
      },
    }, fx.ticketWorktree, sig)).rejects.toThrow(LaneError)
    // Recovery ref remains intact!
    expect(git(fx.ticketWorktree, 'rev-parse', recoveryRefName(b7.id, 1))).toBe(a7.kind === 'commit' ? a7.oid : '')
  }, 30_000)

  it('publishes cleanly on a detached HEAD checkout without attaching a branch', async () => {
    const fx = createRepoFixture()
    git(fx.ticketWorktree, 'checkout', '--detach', 'HEAD')
    const lanes = gitLanes(fx.makeHost())
    const sig = AbortSignal.timeout(30_000)
    const origin = await lanes.baseline(fx.ticketWorktree, sig)
    expect(origin.ref).toBeNull()

    const batch: LaneBatch = { assignmentId: 'a-det', firstRound: 1, id: randomUUID(), origin }
    const lane = await lanes.create(batch, { step: 's1', round: 1 }, sig)
    expect(lane).toBe(laneDirectory(fx.stateDir, batch.id, 1))
    writeRel(lane, 'src/detached.ts', 'export const detached = 1\n')
    const audit = await lanes.seal(batch, { step: 's1', round: 1 }, ['src/**'], sig)
    const target = await lanes.integrate(batch, [{ step: 's1', round: 1, audit }], sig)
    await lanes.publish(batch, target!, sig)

    expect(git(fx.ticketWorktree, 'rev-parse', 'HEAD')).toBe(target)
    expect(() => git(fx.ticketWorktree, 'symbolic-ref', '--quiet', 'HEAD')).toThrow()
    expect(readFileSync(join(fx.ticketWorktree, 'src/detached.ts'), 'utf8')).toBe('export const detached = 1\n')
  }, 30_000)
})
