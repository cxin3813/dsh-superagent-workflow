/**
 * Isolated Git worktree lane management, temporary-index `allowed_paths` auditing,
 * deterministic sequential trial integration, single-shot CAS publication, and ownership-verified cleanup.
 */
import { randomUUID } from 'node:crypto'
import { lstat, mkdir, readdir, readFile, realpath, rename, rm, rmdir, unlink, writeFile } from 'node:fs/promises'
import { lstatSync, existsSync, realpathSync } from 'node:fs'
import { basename, dirname, isAbsolute, join, normalize, relative, resolve, sep } from 'node:path'
import type { Readable } from 'node:stream'
import type { SubprocessRuntime } from '@deepseek-ai/dsh-subprocess'
import { z } from 'zod'
import { GIT_LOCATION, workerGitConfig } from '../../infra/environment.ts'
import type { Turn } from '../../workflow/router.ts'
import { Oid, type Audit, type Baseline, type BatchKey, type BatchRecord } from './contracts.ts'

const UUID_SCHEMA = z.uuid()
const OWNER_SCHEMA = z.strictObject({
  version: z.literal(1),
  batchId: z.uuid(),
  assignmentId: z.string().min(1),
  firstRound: z.int().positive(),
  commonDir: z.string().min(1),
  root: z.string().min(1),
})
type OwnerFile = z.infer<typeof OWNER_SCHEMA>

const DEFAULT_GIT_TIMEOUT_MS = 60_000
const DEFAULT_MAX_STDOUT_BYTES = 16 * 1024 * 1024
const GIT_SAFE_CONFIG = [
  '-c', 'commit.gpgSign=false',
  '-c', 'core.hooksPath=/dev/null',
  '-c', 'rerere.enabled=false',
  '-c', 'rerere.autoUpdate=false',
  '-c', 'core.quotePath=false',
] as const
const UNFINISHED_OP_MARKERS = [
  'MERGE_HEAD', 'REBASE_HEAD', 'CHERRY_PICK_HEAD', 'REVERT_HEAD', 'BISECT_LOG',
  'rebase-merge', 'rebase-apply', 'index.lock',
] as const

export interface LaneHost {
  readonly stateDir: string
  readonly subprocess: SubprocessRuntime
  gitIdentity(): { login: string; noreply: string }
  /** Optional stdout byte cap override for testing output overflow bounds. */
  readonly maxOutputBytes?: number
}

export interface LaneBatch extends BatchKey {
  readonly origin: Baseline
}

export interface LaneResult extends Turn {
  readonly audit: Audit
}

export type Observation =
  | { kind: 'base' }
  | { kind: 'target' }
  | { kind: 'staged_target' }
  | { kind: 'diverged'; detail: string; paths: string[] }

export interface GitLanes {
  baseline(directory: string, signal: AbortSignal): Promise<Baseline>
  create(batch: LaneBatch, turn: Turn, signal: AbortSignal): Promise<string>
  seal(batch: LaneBatch, turn: Turn, allowed: readonly string[] | undefined, signal: AbortSignal): Promise<Audit>
  integrate(batch: LaneBatch, ordered: readonly LaneResult[], signal: AbortSignal): Promise<string | null>
  observe(batch: LaneBatch, target: string, signal: AbortSignal): Promise<Observation>
  publish(batch: LaneBatch, target: string, signal: AbortSignal): Promise<void>
  removeTurn(batch: LaneBatch, turn: Turn, signal: AbortSignal): Promise<void>
  preserveRecoveryRefs?(batch: LaneBatch, turns: readonly LaneResult[], signal: AbortSignal): Promise<readonly { turn: Turn; ref: string; oid: string }[]>
  cleanup(record: BatchRecord, directory: string, signal: AbortSignal): Promise<void>
}

/** A failed Git invariant or an audited path/merge violation. */
export class LaneError extends Error {
  readonly paths: readonly string[]
  constructor(
    readonly kind: 'baseline' | 'owner' | 'paths' | 'conflict' | 'drift' | 'git',
    message: string,
    paths: readonly string[] = [],
    readonly turn?: Turn,
    options?: ErrorOptions,
  ) {
    super(message, options)
    this.name = 'LaneError'
    this.paths = paths
  }
}

function assertBatchId(id: string): string {
  if (!UUID_SCHEMA.safeParse(id).success) {
    throw new LaneError('owner', `Invalid workflow batch UUID: ${JSON.stringify(id)}`)
  }
  return id
}

function assertRound(round: number): number {
  if (!Number.isInteger(round) || round <= 0) {
    throw new LaneError('owner', `Invalid workflow round: ${String(round)}`)
  }
  return round
}

function canonicalSync(path: string): string {
  const abs = resolve(path)
  try {
    return realpathSync(abs)
  } catch {
    const parts: string[] = []
    let cur = abs
    for (;;) {
      const parent = dirname(cur)
      if (parent === cur) return abs
      parts.push(basename(cur))
      cur = parent
      try {
        return join(realpathSync(cur), ...parts.reverse())
      } catch { /* continue ascending */ }
    }
  }
}

async function canonicalPath(path: string): Promise<string> {
  const abs = resolve(path)
  try {
    return await realpath(abs)
  } catch {
    const parts: string[] = []
    let cur = abs
    for (;;) {
      const parent = dirname(cur)
      if (parent === cur) return abs
      parts.push(basename(cur))
      cur = parent
      try {
        return join(await realpath(cur), ...parts.reverse())
      } catch { /* continue ascending */ }
    }
  }
}

/** Derive the private lane root directory `<realpath(stateDir)>/workflow-lanes/<uuid>`. */
export function laneRootDirectory(stateDir: string, id: string): string {
  return join(canonicalSync(stateDir), 'workflow-lanes', assertBatchId(id))
}

/** Derive the isolated detached worktree directory for one workflow turn round. */
export function laneDirectory(stateDir: string, id: string, round: number): string {
  return join(laneRootDirectory(stateDir, id), `r-${assertRound(round)}`)
}

function integrateDirectory(stateDir: string, id: string): string {
  return join(laneRootDirectory(stateDir, id), 'integrate')
}

function indexDirectory(stateDir: string, id: string): string {
  return join(laneRootDirectory(stateDir, id), 'index')
}

function indexFilePath(stateDir: string, id: string, round: number): string {
  return join(indexDirectory(stateDir, id), String(assertRound(round)))
}

function ownerFilePath(stateDir: string, id: string): string {
  return join(laneRootDirectory(stateDir, id), 'owner.json')
}

/** Private ref namespace owned by one workflow batch. */
export function batchRefPrefix(id: string): string {
  return `refs/dsh-superagent/workflow/${assertBatchId(id)}/`
}

/** Private ref pinning the audited snapshot commit of one turn round. */
export function turnRefName(id: string, round: number): string {
  return `${batchRefPrefix(id)}turn-${assertRound(round)}`
}

/** Private ref pinning the integrated candidate target commit of one batch. */
export function targetRefName(id: string): string {
  return `${batchRefPrefix(id)}target`
}

/** Private recovery ref preserving an audited turn commit separately from temporary lane refs. */
export function recoveryRefName(id: string, round: number): string {
  return `refs/dsh-superagent/recovery/${assertBatchId(id)}/turn-${assertRound(round)}`
}

/** Verify whether `relPath` is a safe repository-relative POSIX path (never absolute, traversal, backslash, NUL, or `.git` metadata in any case). */
export function isSafeProjectPath(relPath: string): boolean {
  if (!relPath || relPath.startsWith('/') || relPath.endsWith('/') || relPath.includes('\\') || relPath.includes('\0')) {
    return false
  }
  const segments = relPath.split('/')
  for (const seg of segments) {
    if (!seg || seg === '.' || seg === '..' || seg.toLowerCase() === '.git') return false
  }
  return true
}

/** Match a single path segment against a wildcard segment (`*` = 0..N codepoints, `?` = 1 codepoint; all other chars literal). */
function matchSegment(seg: string, pat: string): boolean {
  const s = [...seg]
  const p = [...pat]
  const m = p.length
  const n = s.length
  let prev = new Uint8Array(n + 1)
  let curr = new Uint8Array(n + 1)
  prev[0] = 1
  for (let i = 1; i <= m; i++) {
    curr.fill(0)
    const ch = p[i - 1]!
    if (ch === '*') {
      curr[0] = prev[0]!
      for (let j = 1; j <= n; j++) {
        curr[j] = (prev[j]! | curr[j - 1]!)
      }
    } else {
      for (let j = 1; j <= n; j++) {
        if (prev[j - 1] && (ch === '?' || ch === s[j - 1])) {
          curr[j] = 1
        }
      }
    }
    const tmp = prev
    prev = curr
    curr = tmp
  }
  return prev[n] === 1
}

/** Match a repository-relative path against one `allowed_paths` pattern (literal prefix or segment-wise wildcard DP). */
function matchOnePattern(relPath: string, pattern: string): boolean {
  if (!pattern.includes('*') && !pattern.includes('?')) {
    return relPath === pattern || relPath.startsWith(`${pattern}/`)
  }
  const sSegs = relPath.split('/')
  const pSegs = pattern.split('/')
  const m = pSegs.length
  const n = sSegs.length
  // dp[i][j] = whether pSegs[i..] matches sSegs[j..]
  let nextRow = new Uint8Array(n + 1)
  let curRow = new Uint8Array(n + 1)
  nextRow[n] = 1
  for (let i = m - 1; i >= 0; i--) {
    curRow.fill(0)
    const pat = pSegs[i]!
    if (pat === '**') {
      curRow[n] = nextRow[n]!
      for (let j = n - 1; j >= 0; j--) {
        curRow[j] = (nextRow[j]! | curRow[j + 1]!)
      }
    } else {
      for (let j = n - 1; j >= 0; j--) {
        if (nextRow[j + 1] && matchSegment(sSegs[j]!, pat)) {
          curRow[j] = 1
        }
      }
    }
    const tmp = nextRow
    nextRow = curRow
    curRow = tmp
  }
  return nextRow[0] === 1
}

/** Return whether `path` is a safe repository-relative path matching at least one pattern in `patterns`. */
export function matchesAllowedPath(path: string, patterns: readonly string[]): boolean {
  if (!isSafeProjectPath(path)) return false
  if (patterns.length === 0) return false
  for (const pattern of patterns) {
    if (matchOnePattern(path, pattern)) return true
  }
  return false
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: true })

function decodeUtf8Strict(buf: Buffer, label: string): string {
  try {
    return utf8Decoder.decode(buf)
  } catch (error) {
    throw new LaneError('git', `${label}: invalid UTF-8 output from git`, [], undefined, { cause: error })
  }
}

/** Split a NUL-terminated stdout buffer into UTF-8 strings, rejecting missing trailing NUL or invalid UTF-8. */
function parseNulList(buf: Buffer, label: string): string[] {
  if (buf.length === 0) return []
  if (buf[buf.length - 1] !== 0) {
    throw new LaneError('git', `${label}: truncated NUL-delimited git output (missing trailing NUL)`)
  }
  const items: string[] = []
  let start = 0
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] === 0) {
      items.push(decodeUtf8Strict(buf.subarray(start, i), label))
      start = i + 1
    }
  }
  return items
}

interface RawDiffEntry {
  oldMode: string
  newMode: string
  oldOid: string
  newOid: string
  status: string
  path: string
}

/** Parse `git diff-tree --raw --no-renames -z` output into structured entries with file modes. */
function parseRawDiffZ(buf: Buffer, label: string): RawDiffEntry[] {
  const fields = parseNulList(buf, label)
  if (fields.length % 2 !== 0) {
    throw new LaneError('git', `${label}: malformed --raw -z output (odd field count ${fields.length})`)
  }
  const entries: RawDiffEntry[] = []
  for (let i = 0; i < fields.length; i += 2) {
    const meta = fields[i]!
    const path = fields[i + 1]!
    const match = /^:([0-7]{6}) ([0-7]{6}) ([0-9a-f]+) ([0-9a-f]+) ([A-Z0-9]+)$/.exec(meta)
    if (!match) {
      throw new LaneError('git', `${label}: unexpected --raw header ${JSON.stringify(meta)}`)
    }
    entries.push({
      oldMode: match[1]!,
      newMode: match[2]!,
      oldOid: match[3]!,
      newOid: match[4]!,
      status: match[5]!,
      path,
    })
  }
  return entries
}

/** Parse `git status --porcelain=v1 -z` paths (handles rename/copy two-path entries without trimming filenames). */
function parsePorcelainStatusPaths(buf: Buffer): string[] {
  const fields = parseNulList(buf, 'git status')
  const paths: string[] = []
  for (let i = 0; i < fields.length; i++) {
    const entry = fields[i]!
    if (entry.length < 4 || entry[2] !== ' ') {
      throw new LaneError('baseline', `Unexpected git status entry ${JSON.stringify(entry)}`)
    }
    const xy = entry.slice(0, 2)
    const first = entry.slice(3)
    paths.push(first)
    if (xy.includes('R') || xy.includes('C')) {
      const second = fields[++i]
      if (second !== undefined) paths.push(second)
    }
  }
  return [...new Set(paths)]
}

/** Parse `git ls-files -u -z` unmerged paths (`<mode> <oid> <stage>\t<path>\0`). */
function parseUnmergedPaths(buf: Buffer): string[] {
  const fields = parseNulList(buf, 'git ls-files -u')
  const paths: string[] = []
  for (const field of fields) {
    const tab = field.indexOf('\t')
    paths.push(tab >= 0 ? field.slice(tab + 1) : field)
  }
  return [...new Set(paths)]
}

interface WorktreeEntry {
  worktree: string
  head?: string
  branch?: string
  detached: boolean
  locked: boolean
  prunable: boolean
}

/** Parse Git 2.32+ `git worktree list --porcelain` blocks (newline-delimited stanza format). */
function parseWorktreePorcelain(text: string): WorktreeEntry[] {
  const entries: WorktreeEntry[] = []
  let current: WorktreeEntry | undefined
  for (const rawLine of text.split('\n')) {
    const line = rawLine.endsWith('\r') ? rawLine.slice(0, -1) : rawLine
    if (!line) {
      if (current) { entries.push(current); current = undefined }
      continue
    }
    if (line.startsWith('worktree ')) {
      if (current) entries.push(current)
      current = { worktree: line.slice('worktree '.length), detached: false, locked: false, prunable: false }
      continue
    }
    if (!current) continue
    if (line.startsWith('HEAD ')) current.head = line.slice('HEAD '.length)
    else if (line.startsWith('branch ')) current.branch = line.slice('branch '.length)
    else if (line === 'detached') current.detached = true
    else if (line === 'locked' || line.startsWith('locked ')) current.locked = true
    else if (line === 'prunable' || line.startsWith('prunable ')) current.prunable = true
  }
  if (current) entries.push(current)
  return entries
}

async function readStreamBounded(stream: Readable | undefined, maxBytes: number, onOverflow: () => void): Promise<Buffer> {
  if (!stream) return Buffer.alloc(0)
  const chunks: Buffer[] = []
  let total = 0
  for await (const chunk of stream) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array)
    total += buf.length
    if (total > maxBytes) {
      onOverflow()
      stream.destroy()
      throw new LaneError('git', `Git stdout exceeded ${maxBytes} byte limit`)
    }
    chunks.push(buf)
  }
  return Buffer.concat(chunks, total)
}

interface GitExecResult {
  exitCode: number | null
  signal: NodeJS.Signals | null
  stdout: Buffer
  stderr: string
}

interface GitExecOptions {
  cwd: string
  signal: AbortSignal
  indexFile?: string
  withIdentity?: boolean
  timeoutMs?: number
  allowNonZero?: boolean
}

function isSubpath(parent: string, child: string): boolean {
  const rel = relative(parent, child)
  return rel === '' || (!rel.startsWith('..') && !isAbsolute(rel))
}

async function rejectSymlink(path: string, label: string): Promise<void> {
  try {
    const st = await lstat(path)
    if (st.isSymbolicLink()) {
      throw new LaneError('owner', `${label} cannot be a symbolic link: ${path}`)
    }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return
    throw error
  }
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await lstat(path)
    return true
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false
    throw error
  }
}

/** Verify that `target` symlink text inside `relPath` stays inside the worktree and (when set) inside `allowed`. */
function validateSymlinkTarget(relPath: string, linkTarget: string, allowed: readonly string[] | undefined): string | null {
  if (!linkTarget || linkTarget.includes('\0') || isAbsolute(linkTarget)) {
    return `Symlink ${JSON.stringify(relPath)} points to absolute or invalid target ${JSON.stringify(linkTarget)}`
  }
  const dir = dirname(relPath)
  const joined = normalize(dir === '.' ? linkTarget : `${dir}/${linkTarget}`).replaceAll('\\', '/')
  if (!isSafeProjectPath(joined)) {
    return `Symlink ${JSON.stringify(relPath)} escapes repository or targets Git metadata (${JSON.stringify(linkTarget)})`
  }
  if (allowed && allowed.length > 0 && !matchesAllowedPath(joined, allowed)) {
    return `Symlink ${JSON.stringify(relPath)} resolves to ${JSON.stringify(joined)} outside allowed_paths`
  }
  return null
}

/** Create a sanitized Git command runner sharing environment scrubbing, output caps, and process exit waits. */
function createGitRunner(host: LaneHost) {
  const maxStdoutBytes = host.maxOutputBytes ?? DEFAULT_MAX_STDOUT_BYTES
  return async function execGit(args: readonly string[], opts: GitExecOptions): Promise<GitExecResult> {
    const gitConfigPath = workerGitConfig(host.stateDir)
    const env: NodeJS.ProcessEnv = {
      ...Object.fromEntries(GIT_LOCATION.map(name => [name, undefined])),
      GIT_CONFIG_GLOBAL: existsSync(gitConfigPath) ? gitConfigPath : '/dev/null',
      GIT_CONFIG_NOSYSTEM: '1',
      GIT_CONFIG_COUNT: undefined,
      GIT_CONFIG_PARAMETERS: undefined,
      GIT_ASKPASS: '',
      SSH_ASKPASS: undefined,
      GIT_TERMINAL_PROMPT: '0',
      GIT_AUTHOR_NAME: undefined,
      GIT_COMMITTER_NAME: undefined,
      GIT_AUTHOR_EMAIL: undefined,
      GIT_COMMITTER_EMAIL: undefined,
    }
    if (opts.indexFile !== undefined) {
      env.GIT_INDEX_FILE = opts.indexFile
    }
    if (opts.withIdentity) {
      const id = host.gitIdentity()
      env.GIT_AUTHOR_NAME = id.login
      env.GIT_COMMITTER_NAME = id.login
      env.GIT_AUTHOR_EMAIL = id.noreply
      env.GIT_COMMITTER_EMAIL = id.noreply
    }
    const timeoutSignal = AbortSignal.timeout(opts.timeoutMs ?? DEFAULT_GIT_TIMEOUT_MS)
    const combined = AbortSignal.any([opts.signal, timeoutSignal])
    const argv = ['git', ...GIT_SAFE_CONFIG, ...args]
    const handle = host.subprocess.spawn({
      argv,
      cwd: opts.cwd,
      graceMs: 2000,
      signal: combined,
      env,
      stdio: { stdin: 'ignore', stdout: 'pipe', stderr: { maxBytes: 64 * 1024 } },
    })
    let overflowed = false
    const stdoutPromise = readStreamBounded(handle.stdout, maxStdoutBytes, () => {
      overflowed = true
      handle.terminate()
    })
    const [stdoutRes, doneRes] = await Promise.allSettled([stdoutPromise, handle.done])
    if (typeof handle.waitForExit === 'function') {
      await handle.waitForExit(AbortSignal.timeout(2000)).catch(() => {})
    }
    if (stdoutRes.status === 'rejected') {
      if (overflowed || stdoutRes.reason instanceof LaneError) throw stdoutRes.reason
      throw new LaneError('git', `Failed reading stdout of git ${args[0] ?? ''}: ${String(stdoutRes.reason)}`, [], undefined, { cause: stdoutRes.reason })
    }
    if (doneRes.status === 'rejected') {
      throw new LaneError('git', `Failed running git ${args[0] ?? ''}: ${String(doneRes.reason)}`, [], undefined, { cause: doneRes.reason })
    }
    const { exitCode, signal } = doneRes.value
    const stderr = handle.collected.stderr?.readFrom(0).text.trim() ?? ''
    if (!opts.allowNonZero && exitCode !== 0) {
      const why = stderr || (exitCode === null ? `terminated by ${signal ?? 'signal'}` : `exited with ${exitCode}`)
      throw new LaneError('git', `git ${args[0] ?? ''} failed: ${why}`)
    }
    return { exitCode, signal, stdout: stdoutRes.value, stderr }
  }
}

/** Build the concrete `GitLanes` implementation backed by `host.subprocess`. */
export function gitLanes(host: LaneHost): GitLanes {
  const execGit = createGitRunner(host)
  const rootLocks = new Map<string, Promise<string>>()

  async function inspectGitDir(directory: string, signal: AbortSignal): Promise<{
    root: string
    commonDir: string
    gitDir: string
    ref: string | null
    head: string
  }> {
    let st
    try {
      st = await lstat(directory)
    } catch (error) {
      throw new LaneError('baseline', `Ticket directory does not exist: ${directory}`, [], undefined, { cause: error })
    }
    if (st.isSymbolicLink() || !st.isDirectory()) {
      throw new LaneError('baseline', `Ticket directory is not a regular directory: ${directory}`)
    }
    const realDir = await realpath(directory)
    const rev = await execGit(
      ['rev-parse', '--show-toplevel', '--git-common-dir', '--git-dir', '--is-inside-work-tree', '--is-bare-repository'],
      { cwd: realDir, signal, allowNonZero: true },
    )
    if (rev.exitCode !== 0) {
      throw new LaneError('baseline', `Directory is not a Git repository: ${rev.stderr || realDir}`)
    }
    const lines = decodeUtf8Strict(rev.stdout, 'git rev-parse').split('\n').filter((_, idx, arr) => idx < arr.length - 1)
    if (lines.length < 5) {
      throw new LaneError('baseline', `Unexpected git rev-parse output for ${realDir}`)
    }
    const [topRaw, commonRaw, gitRaw, inside, bare] = lines as [string, string, string, string, string]
    if (inside !== 'true' || bare !== 'false') {
      throw new LaneError('baseline', `Directory ${realDir} is not a non-bare Git worktree`)
    }
    const realTop = await canonicalPath(topRaw)
    if (realTop !== realDir) {
      throw new LaneError('baseline', `Directory ${realDir} is not a Git repository root (top-level is ${realTop})`)
    }
    const commonDir = await canonicalPath(isAbsolute(commonRaw) ? commonRaw : resolve(realDir, commonRaw))
    const gitDir = await canonicalPath(isAbsolute(gitRaw) ? gitRaw : resolve(realDir, gitRaw))

    const headRes = await execGit(['rev-parse', '--verify', '--quiet', 'HEAD^{commit}'], { cwd: realDir, signal, allowNonZero: true })
    if (headRes.exitCode !== 0) {
      throw new LaneError('baseline', `Repository ${realDir} has no valid HEAD commit`)
    }
    const head = decodeUtf8Strict(headRes.stdout, 'HEAD').trim()
    if (!Oid.safeParse(head).success) {
      throw new LaneError('baseline', `Invalid HEAD commit OID ${JSON.stringify(head)}`)
    }

    const symRes = await execGit(['symbolic-ref', '--quiet', 'HEAD'], { cwd: realDir, signal, allowNonZero: true })
    let ref: string | null = null
    if (symRes.exitCode === 0) {
      const sym = decodeUtf8Strict(symRes.stdout, 'symbolic-ref').trim()
      if (!sym.startsWith('refs/heads/')) {
        throw new LaneError('baseline', `Unsupported symbolic HEAD ${JSON.stringify(sym)} (expected refs/heads/* or detached HEAD)`)
      }
      ref = sym
    } else if (symRes.exitCode !== 1) {
      throw new LaneError('baseline', `Failed to read symbolic HEAD: ${symRes.stderr}`)
    }

    return { root: realDir, commonDir, gitDir, ref, head }
  }

  async function checkNoUnfinishedOps(gitDir: string, kind: 'baseline' | 'owner' | 'drift'): Promise<void> {
    for (const marker of UNFINISHED_OP_MARKERS) {
      if (await pathExists(join(gitDir, marker))) {
        throw new LaneError(kind, `Git repository has in-progress operation or lock (${marker})`)
      }
    }
  }

  async function ensureBatchRoot(batch: LaneBatch): Promise<string> {
    const prev = rootLocks.get(batch.id)
    const run = (prev ? prev.catch(() => {}) : Promise.resolve()).then(() => ensureBatchRootLocked(batch))
    rootLocks.set(batch.id, run)
    try {
      return await run
    } finally {
      if (rootLocks.get(batch.id) === run) rootLocks.delete(batch.id)
    }
  }

  async function ensureBatchRootLocked(batch: LaneBatch): Promise<string> {
    const lanesBase = join(await canonicalPath(host.stateDir), 'workflow-lanes')
    if (isSubpath(batch.origin.root, lanesBase) || isSubpath(lanesBase, batch.origin.root)) {
      throw new LaneError('owner', 'Private workflow lane root must not overlap ticket repository directory')
    }
    await rejectSymlink(lanesBase, 'workflow-lanes directory')
    await mkdir(lanesBase, { recursive: true, mode: 0o700 })
    const root = laneRootDirectory(host.stateDir, batch.id)
    await rejectSymlink(root, 'workflow batch lane root')

    const ownerPath = ownerFilePath(host.stateDir, batch.id)
    if (await pathExists(ownerPath)) {
      await verifyOwnerFile(batch.id, {
        assignmentId: batch.assignmentId,
        firstRound: batch.firstRound,
        commonDir: batch.origin.commonDir,
        root: batch.origin.root,
      })
      return root
    }
    if (await pathExists(root)) {
      const existing = (await readdir(root)).filter(name => !name.startsWith('owner.json.'))
      if (existing.length > 0) {
        throw new LaneError('owner', `Lane root ${root} already exists without a valid owner.json`)
      }
    } else {
      await mkdir(root, { recursive: true, mode: 0o700 })
    }
    const owner: OwnerFile = {
      version: 1,
      batchId: batch.id,
      assignmentId: batch.assignmentId,
      firstRound: batch.firstRound,
      commonDir: batch.origin.commonDir,
      root: batch.origin.root,
    }
    const tmp = `${ownerPath}.${process.pid}.${randomUUID()}.tmp`
    try {
      await writeFile(tmp, JSON.stringify(owner, null, 2) + '\n', { mode: 0o600 })
      await rename(tmp, ownerPath)
    } catch (error) {
      await unlink(tmp).catch(() => {})
      throw error
    }
    return root
  }

  async function verifyOwnerFile(
    batchId: string,
    expected: { assignmentId: string; firstRound: number; commonDir?: string; root?: string },
  ): Promise<OwnerFile> {
    const root = laneRootDirectory(host.stateDir, batchId)
    await rejectSymlink(join(await canonicalPath(host.stateDir), 'workflow-lanes'), 'workflow-lanes directory')
    await rejectSymlink(root, 'workflow batch lane root')
    const ownerPath = ownerFilePath(host.stateDir, batchId)
    await rejectSymlink(ownerPath, 'owner.json')
    let parsed: OwnerFile
    try {
      const text = await readFile(ownerPath, 'utf8')
      parsed = OWNER_SCHEMA.parse(JSON.parse(text))
    } catch (error) {
      throw new LaneError('owner', `Invalid or unreadable owner.json for batch ${batchId}`, [], undefined, { cause: error })
    }
    if (
      parsed.batchId !== batchId
      || parsed.assignmentId !== expected.assignmentId
      || parsed.firstRound !== expected.firstRound
      || (expected.commonDir !== undefined && parsed.commonDir !== expected.commonDir)
      || (expected.root !== undefined && parsed.root !== expected.root)
    ) {
      throw new LaneError('owner', `Batch ${batchId} ownership metadata does not match expected assignment/repository`)
    }
    return parsed
  }

  async function listWorktrees(cwd: string, signal: AbortSignal): Promise<WorktreeEntry[]> {
    const res = await execGit(['worktree', 'list', '--porcelain'], { cwd, signal })
    const entries = parseWorktreePorcelain(decodeUtf8Strict(res.stdout, 'git worktree list'))
    for (const entry of entries) {
      entry.worktree = await canonicalPath(entry.worktree)
    }
    return entries
  }

  /** Verify a linked worktree at `dir` is detached, non-symlink, strictly inside `expectedRoot`, and bidirectionally owned by `commonDir`. */
  async function verifyOwnedWorktree(dir: string, expectedRoot: string, commonDir: string, signal: AbortSignal): Promise<{ gitDir: string; entry: WorktreeEntry }> {
    await rejectSymlink(expectedRoot, 'workflow batch lane root')
    await rejectSymlink(dir, 'lane worktree')
    const canonRoot = await canonicalPath(expectedRoot)
    const canonDir = await canonicalPath(dir)
    if (!isSubpath(canonRoot, canonDir) || canonDir === canonRoot) {
      throw new LaneError('owner', `Lane worktree ${canonDir} is outside owned batch root ${canonRoot}`)
    }
    const dotGit = join(canonDir, '.git')
    await rejectSymlink(dotGit, 'lane .git file')
    const dotGitStat = await lstat(dotGit).catch(() => undefined)
    if (!dotGitStat || !dotGitStat.isFile()) {
      throw new LaneError('owner', `Lane worktree ${canonDir} is missing a regular .git pointer file`)
    }
    const dotGitText = (await readFile(dotGit, 'utf8')).trim()
    const match = /^gitdir:\s*(.+)$/.exec(dotGitText)
    if (!match) {
      throw new LaneError('owner', `Malformed .git pointer in lane ${canonDir}`)
    }
    const adminDir = await canonicalPath(isAbsolute(match[1]!) ? match[1]! : resolve(canonDir, match[1]!))
    const worktreesAdminRoot = join(commonDir, 'worktrees')
    if (!isSubpath(worktreesAdminRoot, adminDir) || adminDir === worktreesAdminRoot) {
      throw new LaneError('owner', `Lane ${canonDir} gitdir ${adminDir} is not under repository worktrees admin ${worktreesAdminRoot}`)
    }
    const backPointer = (await readFile(join(adminDir, 'gitdir'), 'utf8').catch(() => '')).trim()
    const canonBack = backPointer ? await canonicalPath(isAbsolute(backPointer) ? backPointer : resolve(adminDir, backPointer)) : ''
    if (canonBack !== join(canonDir, '.git')) {
      throw new LaneError('owner', `Lane ${canonDir} admin back-pointer mismatch (${canonBack})`)
    }
    const entries = await listWorktrees(commonDir, signal)
    const entry = entries.find(item => item.worktree === canonDir)
    if (!entry) {
      throw new LaneError('owner', `Lane ${canonDir} is not registered in git worktree list`)
    }
    if (!entry.detached) {
      throw new LaneError('owner', `Lane ${canonDir} is no longer detached`)
    }
    return { gitDir: adminDir, entry }
  }

  /** Remove one owned worktree directory or its exact stale admin entry if the directory was already removed from disk. */
  async function removeOwnedWorktree(dir: string, expectedRoot: string, commonDir: string, signal: AbortSignal): Promise<void> {
    await rejectSymlink(expectedRoot, 'workflow batch lane root')
    await rejectSymlink(dir, 'lane worktree')
    const canonRoot = await canonicalPath(expectedRoot)
    const canonDir = await canonicalPath(dir)
    if (!isSubpath(canonRoot, canonDir) || canonDir === canonRoot) {
      throw new LaneError('owner', `Refusing to remove lane path ${canonDir} outside owned batch root ${canonRoot}`)
    }
    const entries = await listWorktrees(commonDir, signal)
    const entry = entries.find(item => item.worktree === canonDir)
    const dirExists = await pathExists(dir)

    if (!entry && !dirExists) return
    if (entry?.locked) {
      throw new LaneError('owner', `Refusing to remove locked worktree ${canonDir}`)
    }

    if (entry && dirExists) {
      // Verify bidirectional ownership before invoking `git worktree remove --force`.
      await verifyOwnedWorktree(dir, expectedRoot, commonDir, signal)
      await execGit(['worktree', 'remove', '--force', '--', canonDir], { cwd: commonDir, signal })
      return
    }

    if (entry && !dirExists) {
      // Directory already gone: remove ONLY the exact admin entry under `commonDir/worktrees/<name>` whose `gitdir` points to `<canonDir>/.git`.
      const adminRoot = join(commonDir, 'worktrees')
      if (await pathExists(adminRoot)) {
        const names = await readdir(adminRoot)
        for (const name of names) {
          const adminDir = join(adminRoot, name)
          const back = (await readFile(join(adminDir, 'gitdir'), 'utf8').catch(() => '')).trim()
          if (!back) continue
          const canonBack = await canonicalPath(isAbsolute(back) ? back : resolve(adminDir, back))
          if (canonBack === join(canonDir, '.git')) {
            if (await pathExists(join(adminDir, 'locked'))) {
              throw new LaneError('owner', `Refusing to remove locked worktree admin entry ${adminDir}`)
            }
            await rm(adminDir, { recursive: true, force: true })
            return
          }
        }
      }
      return
    }

    // Not registered in git worktree list, but non-symlink directory exists strictly inside our owned batch UUID root.
    await rejectSymlink(dir, 'unregistered lane directory')
    await rm(dir, { recursive: true, force: true })
  }

  /** Verify whether `existingOid` has the exact same linear single-parent commit chain (trees + messages anchored at `base`) as `currentOid`. */
  async function matchesIntegratedChain(cwd: string, base: string, existingOid: string, currentOid: string, signal: AbortSignal): Promise<boolean> {
    if (existingOid === currentOid) return true
    const inspectChain = async (tip: string): Promise<{ tree: string; subject: string }[] | null> => {
      const anc = await execGit(['merge-base', '--is-ancestor', base, tip], { cwd, signal, allowNonZero: true })
      if (anc.exitCode !== 0) return null
      const revListRes = await execGit(['rev-list', '--reverse', `${base}..${tip}`], { cwd, signal, allowNonZero: true })
      if (revListRes.exitCode !== 0) return null
      const oids = decodeUtf8Strict(revListRes.stdout, 'rev-list').split('\n').filter(Boolean)
      if (oids.length === 0) return null
      const chain: { tree: string; subject: string }[] = []
      let expectedParent = base
      for (const oid of oids) {
        const meta = await execGit(['show', '-s', '--format=%P%x00%T%x00%B', oid], { cwd, signal, allowNonZero: true })
        if (meta.exitCode !== 0) return null
        const parts = decodeUtf8Strict(meta.stdout, 'commit meta').split('\0')
        if (parts.length < 3) return null
        const parents = parts[0]!.trim().split(' ').filter(Boolean)
        if (parents.length !== 1 || parents[0] !== expectedParent) return null
        chain.push({ tree: parts[1]!.trim(), subject: parts.slice(2).join('\0').trim() })
        expectedParent = oid
      }
      return chain
    }
    const [existingChain, currentChain] = await Promise.all([inspectChain(existingOid), inspectChain(currentOid)])
    if (!existingChain || !currentChain || existingChain.length !== currentChain.length) return false
    return existingChain.every((item, i) => item.tree === currentChain[i]!.tree && item.subject === currentChain[i]!.subject)
  }

  async function verifyOriginStillMatches(origin: Baseline, signal: AbortSignal, kind: 'owner' | 'drift'): Promise<{
    root: string; commonDir: string; gitDir: string; ref: string | null; head: string
  }> {
    let info
    try {
      info = await inspectGitDir(origin.root, signal)
    } catch (error) {
      throw new LaneError(kind, error instanceof Error ? error.message : String(error), [], undefined, { cause: error })
    }
    if (info.root !== origin.root || info.commonDir !== origin.commonDir || info.gitDir !== origin.gitDir) {
      throw new LaneError(kind, `Ticket repository identity changed (expected ${origin.root} / ${origin.commonDir})`)
    }
    return info
  }

  async function cleanAtCommit(root: string, commit: string, signal: AbortSignal): Promise<{ clean: boolean; paths: string[] }> {
    const [cached, worktree, untracked] = await Promise.all([
      execGit(['diff', '--cached', '--no-renames', '--name-only', '-z', commit, '--'], { cwd: root, signal }),
      execGit(['diff', '--no-renames', '--name-only', '-z', '--'], { cwd: root, signal }),
      execGit(['ls-files', '--others', '--exclude-standard', '-z'], { cwd: root, signal }),
    ])
    const paths = [...new Set([
      ...parseNulList(cached.stdout, 'diff --cached'),
      ...parseNulList(worktree.stdout, 'diff worktree'),
      ...parseNulList(untracked.stdout, 'ls-files --others'),
    ])]
    return { clean: paths.length === 0, paths }
  }

  return {
    async baseline(directory, signal) {
      const info = await inspectGitDir(directory, signal)
      await checkNoUnfinishedOps(info.gitDir, 'baseline')
      const sparse = await execGit(['config', '--bool', '--get', 'core.sparseCheckout'], { cwd: info.root, signal, allowNonZero: true })
      if (sparse.exitCode === 0 && decodeUtf8Strict(sparse.stdout, 'sparseCheckout').trim() === 'true') {
        throw new LaneError('baseline', `Sparse checkout repository is not supported for managed Git lanes: ${info.root}`)
      }
      const unmerged = await execGit(['ls-files', '-u', '-z'], { cwd: info.root, signal })
      const unmergedPaths = parseUnmergedPaths(unmerged.stdout)
      if (unmergedPaths.length > 0) {
        throw new LaneError('baseline', `Repository index has unresolved conflicts: ${unmergedPaths.map(p => JSON.stringify(p)).join(', ')}`, unmergedPaths)
      }
      const status = await execGit(['status', '--porcelain=v1', '-z', '--untracked-files=all'], { cwd: info.root, signal })
      const dirtyPaths = parsePorcelainStatusPaths(status.stdout)
      if (dirtyPaths.length > 0) {
        throw new LaneError(
          'baseline',
          `Ticket workspace is dirty and cannot start managed Git lanes: ${dirtyPaths.map(p => JSON.stringify(p)).join(', ')}`,
          dirtyPaths,
        )
      }
      return {
        root: info.root,
        commonDir: info.commonDir,
        gitDir: info.gitDir,
        ref: info.ref,
        base: info.head,
      }
    },

    async create(batch, turn, signal) {
      await verifyOriginStillMatches(batch.origin, signal, 'owner')
      const root = await ensureBatchRoot(batch)
      const laneDir = laneDirectory(host.stateDir, batch.id, turn.round)
      const entries = await listWorktrees(batch.origin.commonDir, signal)
      const registered = entries.find(item => item.worktree === laneDir)
      const exists = await pathExists(laneDir)

      if (registered || exists) {
        if (!registered || !exists) {
          throw new LaneError('owner', `Partial or unregistered lane worktree detected at ${laneDir}`, [], turn)
        }
        const { gitDir } = await verifyOwnedWorktree(laneDir, root, batch.origin.commonDir, signal)
        await checkNoUnfinishedOps(gitDir, 'owner')
        const laneInfo = await inspectGitDir(laneDir, signal)
        if (laneInfo.commonDir !== batch.origin.commonDir || laneInfo.ref !== null) {
          throw new LaneError('owner', `Existing lane ${laneDir} does not match batch repository or detached state`, [], turn)
        }
        return laneDir
      }

      await execGit(['worktree', 'add', '--detach', '--', laneDir, batch.origin.base], { cwd: batch.origin.root, signal })
      await verifyOwnedWorktree(laneDir, root, batch.origin.commonDir, signal)
      const createdInfo = await inspectGitDir(laneDir, signal)
      if (createdInfo.head !== batch.origin.base || createdInfo.ref !== null) {
        throw new LaneError('owner', `Newly created lane ${laneDir} HEAD ${createdInfo.head} does not match baseline ${batch.origin.base}`, [], turn)
      }
      return laneDir
    },

    async seal(batch, turn, allowed, signal) {
      await verifyOwnerFile(batch.id, {
        assignmentId: batch.assignmentId,
        firstRound: batch.firstRound,
        commonDir: batch.origin.commonDir,
        root: batch.origin.root,
      })
      const root = laneRootDirectory(host.stateDir, batch.id)
      const laneDir = laneDirectory(host.stateDir, batch.id, turn.round)
      const { gitDir } = await verifyOwnedWorktree(laneDir, root, batch.origin.commonDir, signal)
      await checkNoUnfinishedOps(gitDir, 'owner')

      const laneInfo = await inspectGitDir(laneDir, signal)
      if (laneInfo.root !== laneDir || laneInfo.commonDir !== batch.origin.commonDir) {
        throw new LaneError('owner', `Lane ${laneDir} repository identity mismatch`, [], turn)
      }
      if (laneInfo.ref !== null) {
        throw new LaneError('owner', `Lane ${laneDir} switched to branch ${laneInfo.ref}; detached HEAD is required`, [], turn)
      }
      const unmerged = await execGit(['ls-files', '-u', '-z'], { cwd: laneDir, signal })
      const unmergedPaths = parseUnmergedPaths(unmerged.stdout)
      if (unmergedPaths.length > 0) {
        throw new LaneError('owner', `Lane ${laneDir} has unresolved index conflicts`, unmergedPaths, turn)
      }
      const anc = await execGit(['merge-base', '--is-ancestor', batch.origin.base, laneInfo.head], { cwd: laneDir, signal, allowNonZero: true })
      if (anc.exitCode !== 0) {
        throw new LaneError('owner', `Lane ${laneDir} HEAD ${laneInfo.head} is not descended from baseline ${batch.origin.base}`, [], turn)
      }

      // Collect changes already in lane HEAD, real staging area, and newly created ignored files (normal lane env).
      const [headDiffRes, cachedDiffRes, ignoredRes] = await Promise.all([
        laneInfo.head !== batch.origin.base
          ? execGit(['diff', '--no-renames', '--name-only', '-z', batch.origin.base, laneInfo.head, '--'], { cwd: laneDir, signal })
          : Promise.resolve({ exitCode: 0, signal: null, stdout: Buffer.alloc(0), stderr: '' }),
        execGit(['diff', '--cached', '--no-renames', '--name-only', '-z', batch.origin.base, '--'], { cwd: laneDir, signal }),
        execGit(['ls-files', '--others', '--ignored', '--exclude-standard', '-z'], { cwd: laneDir, signal }),
      ])
      const headDiffPaths = parseNulList(headDiffRes.stdout, 'lane head diff')
      const cachedDiffPaths = parseNulList(cachedDiffRes.stdout, 'lane cached diff')
      const ignoredPaths = parseNulList(ignoredRes.stdout, 'lane ignored files')

      // Stage working tree into a fresh private temporary index (never touching the real lane index or process env).
      const idxDir = indexDirectory(host.stateDir, batch.id)
      await rejectSymlink(idxDir, 'lane index directory')
      await mkdir(idxDir, { recursive: true, mode: 0o700 })
      const idxFile = indexFilePath(host.stateDir, batch.id, turn.round)
      const idxLock = `${idxFile}.lock`
      await rejectSymlink(idxFile, 'temp index file')
      await rejectSymlink(idxLock, 'temp index lock file')
      await rm(idxFile, { force: true })
      await rm(idxLock, { force: true })

      let tempCachedPaths: string[] = []
      let treeOid = ''
      try {
        await execGit(['read-tree', batch.origin.base], { cwd: laneDir, signal, indexFile: idxFile })
        await execGit(['add', '-A', '--', '.'], { cwd: laneDir, signal, indexFile: idxFile })
        const tempDiffRes = await execGit(['diff', '--cached', '--no-renames', '--name-only', '-z', batch.origin.base, '--'], { cwd: laneDir, signal, indexFile: idxFile })
        tempCachedPaths = parseNulList(tempDiffRes.stdout, 'temp index diff')
        const writeTreeRes = await execGit(['write-tree'], { cwd: laneDir, signal, indexFile: idxFile })
        treeOid = decodeUtf8Strict(writeTreeRes.stdout, 'write-tree').trim()
        if (!Oid.safeParse(treeOid).success) {
          throw new LaneError('git', `Invalid tree OID produced by write-tree: ${JSON.stringify(treeOid)}`, [], turn)
        }
      } finally {
        await unlink(idxFile).catch(() => {})
        await unlink(idxLock).catch(() => {})
      }

      // Inspect exact modes of every changed entry in B -> W using --raw -z (reliably catches 160000 gitlinks & 120000 symlinks).
      const rawTreeRes = await execGit(['diff-tree', '-r', '--no-commit-id', '--no-renames', '--raw', '-z', batch.origin.base, treeOid, '--'], { cwd: laneDir, signal })
      const rawEntries = parseRawDiffZ(rawTreeRes.stdout, 'diff-tree --raw')
      const treePaths: string[] = []
      const treePathSet = new Set<string>()
      const modeViolations: string[] = []
      for (const entry of rawEntries) {
        treePaths.push(entry.path)
        treePathSet.add(entry.path)
        if (entry.oldMode === '160000' || entry.newMode === '160000') {
          modeViolations.push(`gitlink/nested-repo: ${JSON.stringify(entry.path)}`)
          continue
        }
        if (entry.newMode === '120000') {
          const blobRes = await execGit(['cat-file', 'blob', entry.newOid], { cwd: laneDir, signal })
          const linkTarget = decodeUtf8Strict(blobRes.stdout, 'symlink blob')
          const symlinkProblem = validateSymlinkTarget(entry.path, linkTarget, allowed)
          if (symlinkProblem) modeViolations.push(symlinkProblem)
          continue
        }
        if (entry.newMode !== '000000' && entry.newMode !== '100644' && entry.newMode !== '100755') {
          modeViolations.push(`unsupported mode ${entry.newMode} at ${JSON.stringify(entry.path)}`)
        }
      }
      if (modeViolations.length > 0) {
        throw new LaneError(
          'paths',
          `Step "${turn.step}" (round ${turn.round}) produced non-auditable Git entries: ${modeViolations.join('; ')}`,
          treePaths,
          turn,
        )
      }

      // Detect tracked/staged/committed files that became ignored and would silently vanish from W.
      const ignoredSet = new Set(ignoredPaths)
      const lostTracked: string[] = []
      for (const p of new Set([...headDiffPaths, ...cachedDiffPaths])) {
        if (ignoredSet.has(p) && !treePathSet.has(p)) lostTracked.push(p)
      }
      if (lostTracked.length > 0) {
        throw new LaneError(
          'paths',
          `Step "${turn.step}" (round ${turn.round}) has staged/committed files hidden by ignore rules: ${lostTracked.map(p => JSON.stringify(p)).join(', ')}`,
          lostTracked,
          turn,
        )
      }

      // Audit the union of tree paths, temp index diff, real index diff, lane HEAD diff, and newly created ignored files.
      const allObserved = [...new Set([...treePaths, ...tempCachedPaths, ...cachedDiffPaths, ...headDiffPaths, ...ignoredPaths])]
      const violations: string[] = []
      for (const p of allObserved) {
        if (!isSafeProjectPath(p)) {
          violations.push(p)
        } else if (allowed && allowed.length > 0 && !matchesAllowedPath(p, allowed)) {
          violations.push(p)
        }
      }
      if (violations.length > 0) {
        throw new LaneError(
          'paths',
          `Step "${turn.step}" (round ${turn.round}) modified paths outside allowed_paths: ${violations.map(p => JSON.stringify(p)).join(', ')}`,
          violations,
          turn,
        )
      }

      // Compare audited tree W to baseline tree; empty diff produces explicit `empty` audit (no commit or ref).
      const baseTreeRes = await execGit(['rev-parse', '--verify', `${batch.origin.base}^{tree}`], { cwd: laneDir, signal })
      const baseTree = decodeUtf8Strict(baseTreeRes.stdout, 'base tree').trim()
      if (treeOid === baseTree) {
        return { kind: 'empty' }
      }

      const ref = turnRefName(batch.id, turn.round)
      const message = `dsh-superagent workflow batch ${batch.id} step ${turn.step} round ${turn.round}`
      const existingRef = await execGit(['rev-parse', '--verify', '--quiet', ref], { cwd: laneDir, signal, allowNonZero: true })
      if (existingRef.exitCode === 0) {
        const existingOid = decodeUtf8Strict(existingRef.stdout, 'existing turn ref').trim()
        const parentsRes = await execGit(['rev-list', '--parents', '-n', '1', existingOid], { cwd: laneDir, signal })
        const existingTreeRes = await execGit(['rev-parse', '--verify', `${existingOid}^{tree}`], { cwd: laneDir, signal })
        const existingMsgRes = await execGit(['log', '-1', '--format=%B', existingOid], { cwd: laneDir, signal })
        const parents = decodeUtf8Strict(parentsRes.stdout, 'parents').trim().split(' ')
        const existingTree = decodeUtf8Strict(existingTreeRes.stdout, 'existing tree').trim()
        const existingMsg = decodeUtf8Strict(existingMsgRes.stdout, 'existing msg').trim()
        if (parents.length !== 2 || parents[1] !== batch.origin.base || existingTree !== treeOid || existingMsg !== message) {
          throw new LaneError('owner', `Existing private ref ${ref} conflicts with audited snapshot for ${turn.step}#${turn.round}`, [], turn)
        }
        return { kind: 'commit', oid: existingOid, paths: [...new Set(treePaths)].sort() }
      }

      const commitRes = await execGit(
        ['commit-tree', treeOid, '-p', batch.origin.base, '-m', message],
        { cwd: laneDir, signal, withIdentity: true },
      )
      const commitOid = decodeUtf8Strict(commitRes.stdout, 'commit-tree').trim()
      if (!Oid.safeParse(commitOid).success) {
        throw new LaneError('git', `Invalid commit OID produced by commit-tree: ${JSON.stringify(commitOid)}`, [], turn)
      }
      await execGit(['update-ref', ref, commitOid, ''], { cwd: laneDir, signal })
      return { kind: 'commit', oid: commitOid, paths: [...new Set(treePaths)].sort() }
    },

    async integrate(batch, ordered, signal) {
      await verifyOwnerFile(batch.id, {
        assignmentId: batch.assignmentId,
        firstRound: batch.firstRound,
        commonDir: batch.origin.commonDir,
        root: batch.origin.root,
      })
      const selected = ordered.filter((item): item is LaneResult & { audit: Extract<Audit, { kind: 'commit' }> } => item.audit.kind === 'commit')
      if (selected.length === 0) return null

      // Verify every selected turn commit ref, single-parent link to B, and audited path set before trial merge.
      for (const item of selected) {
        const ref = turnRefName(batch.id, item.round)
        const refRes = await execGit(['rev-parse', '--verify', '--quiet', ref], { cwd: batch.origin.root, signal, allowNonZero: true })
        if (refRes.exitCode !== 0 || decodeUtf8Strict(refRes.stdout, 'turn ref').trim() !== item.audit.oid) {
          throw new LaneError('owner', `Private ref ${ref} does not match audited commit ${item.audit.oid}`, [], { step: item.step, round: item.round })
        }
        const parentsRes = await execGit(['rev-list', '--parents', '-n', '1', item.audit.oid], { cwd: batch.origin.root, signal })
        const parents = decodeUtf8Strict(parentsRes.stdout, 'turn parents').trim().split(' ')
        if (parents.length !== 2 || parents[1] !== batch.origin.base) {
          throw new LaneError('owner', `Audited commit ${item.audit.oid} does not have sole parent ${batch.origin.base}`, [], { step: item.step, round: item.round })
        }
        const diffRes = await execGit(['diff-tree', '-r', '--no-commit-id', '--no-renames', '--name-only', '-z', batch.origin.base, item.audit.oid, '--'], { cwd: batch.origin.root, signal })
        const actualPaths = [...new Set(parseNulList(diffRes.stdout, 'verify turn diff'))].sort()
        const expectedPaths = [...new Set(item.audit.paths)].sort()
        if (actualPaths.length !== expectedPaths.length || actualPaths.some((p, i) => p !== expectedPaths[i])) {
          throw new LaneError('owner', `Audited commit ${item.audit.oid} paths do not match recorded audit`, actualPaths, { step: item.step, round: item.round })
        }
      }

      const root = laneRootDirectory(host.stateDir, batch.id)
      const intDir = integrateDirectory(host.stateDir, batch.id)
      // Remove any leftover integrate worktree from an earlier interrupted trial.
      await removeOwnedWorktree(intDir, root, batch.origin.commonDir, signal)
      await execGit(['worktree', 'add', '--detach', '--', intDir, batch.origin.base], { cwd: batch.origin.root, signal })

      try {
        let currentOid = batch.origin.base
        const integratedTurns: Turn[] = []
        const unionPaths = new Set<string>()

        for (const item of selected) {
          const pick = await execGit(['cherry-pick', '--no-commit', '-X', 'no-renames', item.audit.oid], { cwd: intDir, signal, allowNonZero: true })
          if (pick.exitCode !== 0) {
            const [uDiff, uFiles] = await Promise.all([
              execGit(['diff', '--name-only', '--diff-filter=U', '-z'], { cwd: intDir, signal, allowNonZero: true }),
              execGit(['ls-files', '-u', '-z'], { cwd: intDir, signal, allowNonZero: true }),
            ])
            const conflictPaths = [...new Set([
              ...(uDiff.exitCode === 0 ? parseNulList(uDiff.stdout, 'conflict diff') : []),
              ...(uFiles.exitCode === 0 ? parseUnmergedPaths(uFiles.stdout) : []),
            ])].sort()
            if (conflictPaths.length > 0 || /conflict/i.test(pick.stderr)) {
              const prior = integratedTurns.map(t => `${t.step}#${t.round}`).join(', ')
              throw new LaneError(
                'conflict',
                `Merge conflict while integrating step "${item.step}" (round ${item.round})${prior ? ` after [${prior}]` : ''}: ${conflictPaths.map(p => JSON.stringify(p)).join(', ') || pick.stderr}`,
                conflictPaths,
                { step: item.step, round: item.round },
              )
            }
            throw new LaneError(
              'git',
              `git cherry-pick failed for step "${item.step}" (round ${item.round}): ${pick.stderr}`,
              [],
              { step: item.step, round: item.round },
            )
          }

          const nextTreeRes = await execGit(['write-tree'], { cwd: intDir, signal })
          const nextTree = decodeUtf8Strict(nextTreeRes.stdout, 'integrate write-tree').trim()
          const deltaRes = await execGit(['diff-tree', '-r', '--no-commit-id', '--no-renames', '--raw', '-z', currentOid, nextTree, '--'], { cwd: intDir, signal })
          const deltaEntries = parseRawDiffZ(deltaRes.stdout, 'integrate delta')

          if (deltaEntries.length === 0) {
            // Identical tree (e.g. two lanes produced the exact same change): skip creating an empty commit.
            integratedTurns.push({ step: item.step, round: item.round })
            continue
          }

          const allowedForTurn = new Set(item.audit.paths)
          const unexpected: string[] = []
          for (const entry of deltaEntries) {
            if (entry.oldMode === '160000' || entry.newMode === '160000' || !allowedForTurn.has(entry.path)) {
              unexpected.push(entry.path)
            }
          }
          if (unexpected.length > 0) {
            throw new LaneError(
              'paths',
              `Trial integration of step "${item.step}" (round ${item.round}) touched paths outside its audited set: ${unexpected.map(p => JSON.stringify(p)).join(', ')}`,
              unexpected,
              { step: item.step, round: item.round },
            )
          }

          const msg = `dsh-superagent workflow integrate batch ${batch.id} step ${item.step} round ${item.round}`
          const nextCommitRes = await execGit(['commit-tree', nextTree, '-p', currentOid, '-m', msg], { cwd: intDir, signal, withIdentity: true })
          const nextCommit = decodeUtf8Strict(nextCommitRes.stdout, 'integrate commit-tree').trim()
          await execGit(['update-ref', '--no-deref', 'HEAD', nextCommit, currentOid], { cwd: intDir, signal })
          currentOid = nextCommit
          for (const p of item.audit.paths) unionPaths.add(p)
          integratedTurns.push({ step: item.step, round: item.round })
        }

        if (currentOid === batch.origin.base) return null

        // Final audit check: B -> T paths must remain within the union of selected audited paths.
        const totalRes = await execGit(['diff-tree', '-r', '--no-commit-id', '--no-renames', '--raw', '-z', batch.origin.base, currentOid, '--'], { cwd: intDir, signal })
        const totalEntries = parseRawDiffZ(totalRes.stdout, 'integrate total')
        const badTotal = totalEntries
          .filter(e => e.oldMode === '160000' || e.newMode === '160000' || !unionPaths.has(e.path))
          .map(e => e.path)
        if (badTotal.length > 0) {
          throw new LaneError('paths', `Integrated candidate commit touched unauthorized paths: ${badTotal.map(p => JSON.stringify(p)).join(', ')}`, badTotal)
        }

        const tRef = targetRefName(batch.id)
        const existingTarget = await execGit(['rev-parse', '--verify', '--quiet', tRef], { cwd: batch.origin.root, signal, allowNonZero: true })
        if (existingTarget.exitCode === 0) {
          const existingOid = decodeUtf8Strict(existingTarget.stdout, 'existing target ref').trim()
          if (existingOid !== currentOid) {
            const sameChain = await matchesIntegratedChain(batch.origin.root, batch.origin.base, existingOid, currentOid, signal)
            if (!sameChain) {
              throw new LaneError('owner', `Conflicting target ref ${tRef} already points to ${existingOid} (expected chain matching ${currentOid})`)
            }
            return existingOid
          }
        } else {
          await execGit(['update-ref', tRef, currentOid, ''], { cwd: batch.origin.root, signal })
        }
        return currentOid
      } finally {
        await removeOwnedWorktree(intDir, root, batch.origin.commonDir, AbortSignal.timeout(10_000)).catch(() => {})
      }
    },

    async observe(batch, target, signal) {
      let info
      try {
        info = await verifyOriginStillMatches(batch.origin, signal, 'drift')
      } catch (error) {
        return { kind: 'diverged', detail: error instanceof Error ? error.message : String(error), paths: [] }
      }
      for (const marker of UNFINISHED_OP_MARKERS) {
        if (await pathExists(join(info.gitDir, marker))) {
          return { kind: 'diverged', detail: `Ticket repository has unfinished operation or lock (${marker})`, paths: [] }
        }
      }
      if (info.ref !== batch.origin.ref) {
        return {
          kind: 'diverged',
          detail: `Ticket branch changed from ${batch.origin.ref ?? 'detached HEAD'} to ${info.ref ?? 'detached HEAD'}`,
          paths: [],
        }
      }

      // Verify target OID exists, target ref matches, and B is a strict ancestor of target.
      const tRef = targetRefName(batch.id)
      const [refCheck, ancCheck] = await Promise.all([
        execGit(['rev-parse', '--verify', '--quiet', tRef], { cwd: info.root, signal, allowNonZero: true }),
        execGit(['merge-base', '--is-ancestor', batch.origin.base, target], { cwd: info.root, signal, allowNonZero: true }),
      ])
      if (refCheck.exitCode !== 0 || decodeUtf8Strict(refCheck.stdout, 'observe target ref').trim() !== target) {
        return { kind: 'diverged', detail: `Private target ref ${tRef} is missing or does not match expected target ${target}`, paths: [] }
      }
      if (ancCheck.exitCode !== 0 || target === batch.origin.base) {
        return { kind: 'diverged', detail: `Candidate target ${target} does not descend from baseline ${batch.origin.base}`, paths: [] }
      }

      const unmerged = await execGit(['ls-files', '-u', '-z'], { cwd: info.root, signal })
      const unmergedPaths = parseUnmergedPaths(unmerged.stdout)
      if (unmergedPaths.length > 0) {
        return { kind: 'diverged', detail: 'Ticket index contains unmerged entries', paths: unmergedPaths }
      }

      if (info.head === batch.origin.base) {
        const atBase = await cleanAtCommit(info.root, batch.origin.base, signal)
        if (atBase.clean) return { kind: 'base' }
        const atTarget = await cleanAtCommit(info.root, target, signal)
        if (atTarget.clean) return { kind: 'staged_target' }
        return { kind: 'diverged', detail: 'Ticket workspace has partial or uncommitted changes relative to baseline', paths: atBase.paths }
      }

      if (info.head === target) {
        const atTarget = await cleanAtCommit(info.root, target, signal)
        if (atTarget.clean) return { kind: 'target' }
        return { kind: 'diverged', detail: 'Ticket HEAD is at target commit but working tree/index is dirty', paths: atTarget.paths }
      }

      return {
        kind: 'diverged',
        detail: `Ticket HEAD moved to ${info.head} (expected baseline ${batch.origin.base} or target ${target})`,
        paths: [],
      }
    },

    async publish(batch, target, signal) {
      const obs = await this.observe(batch, target, signal)
      if (obs.kind === 'target') return
      if (obs.kind === 'diverged') {
        throw new LaneError('drift', obs.detail, obs.paths)
      }

      if (obs.kind === 'base') {
        // Targeted ignored-file collision check strictly on B -> T changed paths and their ancestor prefixes (never repo-wide).
        const diffRes = await execGit(['diff-tree', '-r', '--no-commit-id', '--no-renames', '--raw', '-z', batch.origin.base, target, '--'], { cwd: batch.origin.root, signal })
        const entries = parseRawDiffZ(diffRes.stdout, 'publish diff-tree')
        const collisions: string[] = []
        const checkedAncestors = new Set<string>()
        for (const entry of entries) {
          if (entry.oldMode === '000000' && entry.newMode !== '000000') {
            // Newly added file: must not collide with an existing ignored file/dir on disk.
            if (await pathExists(join(batch.origin.root, entry.path))) {
              collisions.push(entry.path)
            }
          }
          if (entry.newMode !== '000000') {
            const parts = entry.path.split('/')
            for (let i = 1; i < parts.length; i++) {
              const anc = parts.slice(0, i).join('/')
              if (checkedAncestors.has(anc)) continue
              checkedAncestors.add(anc)
              try {
                const st = await lstat(join(batch.origin.root, anc))
                if (!st.isDirectory()) collisions.push(anc)
              } catch { /* ancestor does not exist yet */ }
            }
          }
        }
        if (collisions.length > 0) {
          throw new LaneError(
            'drift',
            `Publishing target ${target} would overwrite existing untracked/ignored path(s): ${collisions.map(p => JSON.stringify(p)).join(', ')}`,
            collisions,
          )
        }

        const refresh = await execGit(['update-index', '--refresh'], { cwd: batch.origin.root, signal, allowNonZero: true })
        if (refresh.exitCode !== 0) {
          throw new LaneError('drift', `Ticket index refresh detected working tree changes before publish: ${refresh.stderr || decodeUtf8Strict(refresh.stdout, 'update-index').trim()}`)
        }
        await execGit(['read-tree', '-m', '-u', batch.origin.base, target], { cwd: batch.origin.root, signal })
        const staged = await cleanAtCommit(batch.origin.root, target, signal)
        if (!staged.clean) {
          throw new LaneError('drift', `After read-tree, ticket index/working tree does not cleanly match target ${target}`, staged.paths)
        }
      }

      // Re-verify symbolic HEAD identity right before compare-and-swap ref update.
      const beforeCas = await verifyOriginStillMatches(batch.origin, signal, 'drift')
      if (beforeCas.ref !== batch.origin.ref) {
        throw new LaneError('drift', `Ticket branch changed before ref update (expected ${batch.origin.ref ?? 'detached'}, got ${beforeCas.ref ?? 'detached'})`)
      }
      if (batch.origin.ref !== null) {
        await execGit(['update-ref', batch.origin.ref, target, batch.origin.base], { cwd: batch.origin.root, signal })
      } else {
        await execGit(['update-ref', '--no-deref', 'HEAD', target, batch.origin.base], { cwd: batch.origin.root, signal })
      }

      const finalObs = await this.observe(batch, target, signal)
      if (finalObs.kind !== 'target') {
        throw new LaneError(
          'drift',
          `Post-publish verification failed (observed ${finalObs.kind}${finalObs.kind === 'diverged' ? `: ${finalObs.detail}` : ''})`,
          finalObs.kind === 'diverged' ? finalObs.paths : [],
        )
      }
    },

    async removeTurn(batch, turn, signal) {
      const root = laneRootDirectory(host.stateDir, batch.id)
      const laneDir = laneDirectory(host.stateDir, batch.id, turn.round)
      const idxFile = indexFilePath(host.stateDir, batch.id, turn.round)
      await rm(idxFile, { force: true }).catch(() => {})
      await rm(`${idxFile}.lock`, { force: true }).catch(() => {})
      if (await pathExists(ownerFilePath(host.stateDir, batch.id))) {
        await verifyOwnerFile(batch.id, {
          assignmentId: batch.assignmentId,
          firstRound: batch.firstRound,
          commonDir: batch.origin.commonDir,
          root: batch.origin.root,
        })
      }
      if (await pathExists(batch.origin.commonDir)) {
        await removeOwnedWorktree(laneDir, root, batch.origin.commonDir, signal)
      } else if (await pathExists(root)) {
        await rejectSymlink(root, 'workflow batch lane root')
        await rejectSymlink(laneDir, 'lane worktree')
        await rm(laneDir, { recursive: true, force: true })
      }
    },

    async preserveRecoveryRefs(batch, turns, signal) {
      const preserved: { turn: Turn; ref: string; oid: string }[] = []
      if (!await pathExists(batch.origin.commonDir)) return preserved
      for (const item of turns) {
        if (item.audit.kind !== 'commit') continue
        const srcRef = turnRefName(batch.id, item.round)
        const srcRes = await execGit(['rev-parse', '--verify', '--quiet', srcRef], { cwd: batch.origin.commonDir, signal, allowNonZero: true })
        if (srcRes.exitCode !== 0 || decodeUtf8Strict(srcRes.stdout, 'source turn ref').trim() !== item.audit.oid) {
          continue
        }
        const recRef = recoveryRefName(batch.id, item.round)
        const existing = await execGit(['rev-parse', '--verify', '--quiet', recRef], { cwd: batch.origin.commonDir, signal, allowNonZero: true })
        if (existing.exitCode === 0) {
          const existingOid = decodeUtf8Strict(existing.stdout, 'existing recovery ref').trim()
          if (existingOid !== item.audit.oid) {
            throw new LaneError('owner', `Recovery ref ${recRef} already points to ${existingOid} (expected ${item.audit.oid})`, [], { step: item.step, round: item.round })
          }
        } else {
          await execGit(['update-ref', recRef, item.audit.oid, ''], { cwd: batch.origin.commonDir, signal })
        }
        preserved.push({ turn: { step: item.step, round: item.round }, ref: recRef, oid: item.audit.oid })
      }
      return preserved
    },

    async cleanup(record, directory, signal) {
      const batchId = assertBatchId(record.id)
      const root = laneRootDirectory(host.stateDir, batchId)
      const ownerPath = ownerFilePath(host.stateDir, batchId)
      const gitPub = record.checkpoint.git
      const knownOrigin = gitPub.kind === 'open' || gitPub.kind === 'prepared' || gitPub.kind === 'publishing'
        ? gitPub.origin
        : undefined

      let owner: OwnerFile | undefined
      if (await pathExists(ownerPath)) {
        owner = await verifyOwnerFile(batchId, {
          assignmentId: record.assignmentId,
          firstRound: record.firstRound,
          ...(knownOrigin ? { commonDir: knownOrigin.commonDir, root: knownOrigin.root } : {}),
        })
      }

      // Determine verified commonDir if repository is still present.
      let commonDir = knownOrigin?.commonDir ?? owner?.commonDir
      if (!commonDir && directory && await pathExists(directory)) {
        const inspected = await inspectGitDir(directory, signal).catch(() => undefined)
        commonDir = inspected?.commonDir
      }

      // Remove every turn worktree, integrate worktree, and temporary index files.
      const rounds = new Set<number>(record.checkpoint.turns.map(t => t.round))
      if (await pathExists(root)) {
        await rejectSymlink(root, 'workflow batch lane root')
        for (const name of await readdir(root)) {
          const m = /^r-(\d+)$/.exec(name)
          if (m) rounds.add(Number(m[1]))
        }
      }

      for (const round of rounds) {
        const laneDir = laneDirectory(host.stateDir, batchId, round)
        if (commonDir && await pathExists(commonDir)) {
          await removeOwnedWorktree(laneDir, root, commonDir, signal)
        } else if (await pathExists(laneDir)) {
          await rejectSymlink(root, 'workflow batch lane root')
          await rejectSymlink(laneDir, 'lane worktree')
          await rm(laneDir, { recursive: true, force: true })
        }
      }

      const intDir = integrateDirectory(host.stateDir, batchId)
      if (commonDir && await pathExists(commonDir)) {
        await removeOwnedWorktree(intDir, root, commonDir, signal)
      } else if (await pathExists(intDir)) {
        await rejectSymlink(root, 'workflow batch lane root')
        await rejectSymlink(intDir, 'integrate worktree')
        await rm(intDir, { recursive: true, force: true })
      }

      // Clean private temporary index files & locks.
      const idxDir = indexDirectory(host.stateDir, batchId)
      if (await pathExists(idxDir)) {
        await rejectSymlink(idxDir, 'lane index directory')
        await rm(idxDir, { recursive: true, force: true })
      }

      // Delete private refs owned by this batch UUID using expected-OID compare-and-delete (failures throw so cleanup_pending stays 1).
      if (commonDir && await pathExists(commonDir)) {
        const expectedRefs = new Map<string, string>()
        for (const tc of record.checkpoint.turns) {
          if (tc.audit?.kind === 'commit') {
            expectedRefs.set(turnRefName(batchId, tc.round), tc.audit.oid)
          }
        }
        if (gitPub.kind === 'prepared' || gitPub.kind === 'publishing') {
          expectedRefs.set(targetRefName(batchId), gitPub.target)
        }
        const prefix = batchRefPrefix(batchId).slice(0, -1)
        const refList = await execGit(['for-each-ref', '--format=%(refname)%00%(objectname)', prefix], { cwd: commonDir, signal })
        if (refList.stdout.length > 0) {
          const lines = decodeUtf8Strict(refList.stdout, 'for-each-ref').split('\n').filter(Boolean)
          for (const line of lines) {
            const sepIdx = line.indexOf('\0')
            if (sepIdx <= 0) continue
            const refName = line.slice(0, sepIdx)
            const actualOid = line.slice(sepIdx + 1)
            if (!refName.startsWith(batchRefPrefix(batchId))) continue
            const expectedOid = expectedRefs.get(refName) ?? actualOid
            await execGit(['update-ref', '-d', refName, expectedOid], { cwd: commonDir, signal })
          }
        }
      }

      // Remove owner.json, batch root, and empty workflow-lanes parent.
      if (await pathExists(ownerPath)) {
        await rejectSymlink(ownerPath, 'owner.json')
        await unlink(ownerPath)
      }
      if (await pathExists(root)) {
        await rmdir(root).catch(async error => {
          if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
            throw new LaneError('owner', `Could not remove non-empty lane root ${root}`, [], undefined, { cause: error })
          }
        })
      }
      const lanesBase = join(await canonicalPath(host.stateDir), 'workflow-lanes')
      await rmdir(lanesBase).catch(() => { /* ENOENT or other active batches remain */ })
    },
  }
}

/**
 * Verify that an already-recorded audited turn ref still points to `expectedOid`,
 * has sole parent `batch.origin.base`, and whose diff paths satisfy `allowed` (for restart reconciliation).
 */
export async function verifyTurnRefAudit(
  host: LaneHost,
  batch: LaneBatch,
  turn: Turn,
  expectedOid: string,
  expectedPaths: readonly string[],
  allowed: readonly string[] | undefined,
  signal: AbortSignal,
): Promise<void> {
  const execGit = createGitRunner(host)
  const run = async (args: readonly string[], allowNonZero = false) => {
    try {
      return await execGit(args, { cwd: batch.origin.commonDir, signal, allowNonZero })
    } catch (error) {
      throw new LaneError('owner', error instanceof Error ? error.message : String(error), [], turn, { cause: error })
    }
  }
  const ref = turnRefName(batch.id, turn.round)
  const refRes = await run(['rev-parse', '--verify', '--quiet', ref], true)
  if (refRes.exitCode !== 0 || decodeUtf8Strict(refRes.stdout, 'verify ref').trim() !== expectedOid) {
    throw new LaneError('owner', `Persisted turn ref ${ref} does not match audited OID ${expectedOid}`, [], turn)
  }
  const parentsRes = await run(['rev-list', '--parents', '-n', '1', expectedOid])
  const parents = decodeUtf8Strict(parentsRes.stdout, 'verify parents').trim().split(' ')
  if (parents.length !== 2 || parents[1] !== batch.origin.base) {
    throw new LaneError('owner', `Audited commit ${expectedOid} parent mismatch`, [], turn)
  }
  const rawRes = await run(['diff-tree', '-r', '--no-commit-id', '--no-renames', '--raw', '-z', batch.origin.base, expectedOid, '--'])
  const entries = parseRawDiffZ(rawRes.stdout, 'verify ref diff')
  const actualPaths = [...new Set(entries.map(e => e.path))].sort()
  const recorded = [...new Set(expectedPaths)].sort()
  if (actualPaths.length !== recorded.length || actualPaths.some((p, i) => p !== recorded[i])) {
    throw new LaneError('owner', `Audited commit ${expectedOid} changed paths differ from checkpoint`, actualPaths, turn)
  }
  const bad: string[] = []
  for (const e of entries) {
    if (e.oldMode === '160000' || e.newMode === '160000' || !isSafeProjectPath(e.path)) {
      bad.push(e.path)
    } else if (e.newMode === '120000') {
      const blobRes = await run(['cat-file', 'blob', e.newOid])
      const linkTarget = decodeUtf8Strict(blobRes.stdout, 'verify symlink blob')
      if (validateSymlinkTarget(e.path, linkTarget, allowed)) bad.push(e.path)
    } else if (allowed && allowed.length > 0 && !matchesAllowedPath(e.path, allowed)) {
      bad.push(e.path)
    }
  }
  if (bad.length > 0) {
    throw new LaneError('paths', `Persisted audited commit ${expectedOid} violates step path constraints`, bad, turn)
  }
}

/** List `<stateDir>/workflow-lanes/<uuid>` directory names that exist on disk without any matching batch ID in `knownBatchIds` (for diagnostic warnings; never auto-deleted without a trusted DB journal). */
export async function listUnownedLaneDirectories(stateDir: string, knownBatchIds: ReadonlySet<string>): Promise<string[]> {
  const base = join(await canonicalPath(stateDir), 'workflow-lanes')
  if (!await pathExists(base)) return []
  const entries = await readdir(base)
  return entries.filter(name => !knownBatchIds.has(name)).map(name => join(base, name))
}

/** Resolve whether `filePath` (absolute or relative to `cwd`) stays inside `cwd` without symlink traversal (including dangling symlinks) or `.git` access, and return its repo-relative POSIX path or an error reason. */
export function resolveGuardedWritePath(
  cwd: string,
  filePath: string,
  allowed: readonly string[] | undefined,
): { ok: true; relPath: string } | { ok: false; reason: string; violationPath?: string } {
  if (!filePath || filePath.includes('\0') || filePath.includes('\\')) {
    return { ok: false, reason: `Write target path ${JSON.stringify(filePath)} is invalid`, violationPath: filePath }
  }
  const rawCwd = resolve(cwd)
  let realCwd: string
  try {
    realCwd = realpathSync(rawCwd)
  } catch {
    return { ok: false, reason: `Step workspace ${cwd} is unavailable` }
  }

  // Convert `filePath` into raw path segments relative to `realCwd` without pre-collapsing symlinks inside the workspace.
  let rawSegments: string[]
  if (isAbsolute(filePath)) {
    const cleaned = filePath.replace(/\/+$/, '')
    const matchesPrefix = (prefix: string): string | undefined => {
      if (cleaned === prefix) return ''
      if (cleaned.startsWith(`${prefix}/`)) return cleaned.slice(prefix.length + 1)
      return undefined
    }
    const stripped = matchesPrefix(realCwd) ?? matchesPrefix(rawCwd)
    if (stripped !== undefined) {
      rawSegments = stripped.split('/')
    } else {
      // Handle macOS-style symlinked parent prefixes (e.g. `/var/...` vs `/private/var/...`) only if the canonical path lands inside `realCwd`.
      const absResolved = resolve(filePath)
      const canonResolved = canonicalSync(absResolved)
      const relCanon = relative(realCwd, canonResolved)
      if (!relCanon || relCanon === '.' || relCanon.startsWith('..') || isAbsolute(relCanon)) {
        return { ok: false, reason: `Write target ${JSON.stringify(filePath)} escapes step workspace`, violationPath: filePath }
      }
      rawSegments = relCanon.split(sep)
    }
  } else {
    rawSegments = filePath.split('/')
  }

  // Walk every component from `realCwd`, inspecting each existing entry with `lstatSync` to catch both live and dangling symlinks.
  let cur = realCwd
  let missingPrefix = false
  for (const part of rawSegments) {
    if (!part || part === '.') continue
    if (part === '..') {
      const parent = dirname(cur)
      const relParent = relative(realCwd, parent)
      if (relParent.startsWith('..') || isAbsolute(relParent)) {
        return { ok: false, reason: `Write target ${JSON.stringify(filePath)} escapes step workspace`, violationPath: filePath }
      }
      cur = parent
      if (missingPrefix) {
        try {
          lstatSync(cur)
          missingPrefix = false
        } catch { /* still missing */ }
      }
      continue
    }
    if (part.toLowerCase() === '.git') {
      return { ok: false, reason: `Write target ${JSON.stringify(filePath)} references forbidden .git segment`, violationPath: filePath }
    }
    cur = join(cur, part)
    if (missingPrefix) continue
    let st
    try {
      st = lstatSync(cur)
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        missingPrefix = true
        continue
      }
      return { ok: false, reason: `Write target ${JSON.stringify(filePath)} could not be inspected`, violationPath: filePath }
    }
    if (st.isSymbolicLink()) {
      let realTarget: string
      try {
        realTarget = realpathSync(cur)
      } catch {
        return { ok: false, reason: `Write target ${JSON.stringify(filePath)} traverses dangling or unresolvable symlink`, violationPath: filePath }
      }
      const relReal = relative(realCwd, realTarget)
      if (!relReal || relReal === '.' || relReal.startsWith('..') || isAbsolute(relReal)) {
        return { ok: false, reason: `Write target ${JSON.stringify(filePath)} traverses symlink outside workspace`, violationPath: filePath }
      }
      if (relReal.split(sep).some(seg => seg.toLowerCase() === '.git')) {
        return { ok: false, reason: `Write target ${JSON.stringify(filePath)} traverses into .git`, violationPath: filePath }
      }
      cur = realTarget
    }
  }
  return checkCanonWrite(realCwd, cur, allowed)
}

function checkCanonWrite(
  realCwd: string,
  canonTarget: string,
  allowed: readonly string[] | undefined,
): { ok: true; relPath: string } | { ok: false; reason: string; violationPath?: string } {
  const relOs = relative(realCwd, canonTarget)
  if (!relOs || relOs === '.' || relOs.startsWith('..') || isAbsolute(relOs)) {
    return { ok: false, reason: `Write target escapes step workspace`, violationPath: relOs || canonTarget }
  }
  const relPosix = relOs.split(sep).join('/')
  if (!isSafeProjectPath(relPosix)) {
    return { ok: false, reason: `Write target ${JSON.stringify(relPosix)} is not a valid project path`, violationPath: relPosix }
  }
  if (allowed && allowed.length > 0 && !matchesAllowedPath(relPosix, allowed)) {
    return {
      ok: false,
      reason: `Write target ${JSON.stringify(relPosix)} is outside allowed_paths [${allowed.join(', ')}]`,
      violationPath: relPosix,
    }
  }
  return { ok: true, relPath: relPosix }
}
