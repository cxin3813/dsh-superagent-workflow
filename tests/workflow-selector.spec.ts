import { describe, expect, it } from 'vitest'
import type { Report } from '../src/workflow/router.ts'
import type { Step } from '../src/workflow/schema.ts'
import { selectExecutor, type Candidate, type Identity } from '../src/workflow/selector.ts'

function stepWith(options?: Step['options']): Step {
  return {
    id: 'review',
    name: 'Review',
    prompt: 'Review changes',
    mode: 'auto',
    output: 'note',
    ...(options ? { options } : {}),
    next: 'done',
  }
}

function candidate(agent: string, provider: string, model: string, hints: string[] = [], reasoningEffort?: string): Candidate {
  return {
    agent,
    route: reasoningEffort ? { provider, model, reasoningEffort } : { provider, model },
    hints,
  }
}

describe('workflow executor selector', () => {
  const claudeSonnet = candidate('claude', 'anthropic', 'sonnet', ['fast'])
  const claudeOpus = candidate('claude', 'anthropic', 'opus', ['careful'])
  const codexSonnet = candidate('codex', 'anthropic', 'sonnet', ['careful', 'fast'])
  const geminiPro = candidate('gemini', 'google', 'pro', ['careful'])

  it('selects the first candidate without hint, matches hints, and falls back on miss', () => {
    const empty = new Map<string, Report>()
    const ids = new Map<number, Identity>()

    expect(selectExecutor(stepWith(), empty, ids, [claudeSonnet, claudeOpus])).toEqual({
      ok: true,
      candidate: claudeSonnet,
    })

    // Hint hits a later candidate.
    expect(selectExecutor(stepWith({ model_hint: 'careful' }), empty, ids, [claudeSonnet, claudeOpus, geminiPro])).toEqual({
      ok: true,
      candidate: claudeOpus,
    })

    // Hint misses -> falls back to first eligible candidate.
    expect(selectExecutor(stepWith({ model_hint: 'unknown-hint' }), empty, ids, [claudeSonnet, claudeOpus])).toEqual({
      ok: true,
      candidate: claudeSonnet,
    })

    // Multiple hint matches -> preserves candidate order.
    expect(selectExecutor(stepWith({ model_hint: 'careful' }), empty, ids, [claudeOpus, geminiPro])).toEqual({
      ok: true,
      candidate: claudeOpus,
    })
  })

  it('enforces review_of independence over model_hint and ignores reasoningEffort differences', () => {
    const completed = new Map<string, Report>([['fix', { step: 'fix', round: 1 }]])
    const identities = new Map<number, Identity>([
      [1, { agent: 'claude', route: { provider: 'anthropic', model: 'opus', reasoningEffort: 'low' } }],
    ])

    // Preferred hint matches the author's identity -> excluded, picks next independent hint match.
    const claudeOpusHigh = candidate('claude', 'anthropic', 'opus', ['careful'], 'high')
    const picked = selectExecutor(
      stepWith({ review_of: ['fix'], model_hint: 'careful' }),
      completed,
      identities,
      [claudeOpusHigh, claudeSonnet, geminiPro],
    )
    expect(picked).toEqual({ ok: true, candidate: geminiPro })

    // Only changing reasoningEffort does not create independence.
    const onlyEffortChanged = selectExecutor(
      stepWith({ review_of: ['fix'] }),
      completed,
      identities,
      [claudeOpusHigh],
    )
    expect(onlyEffortChanged).toEqual({ ok: false, reason: 'no_independent_candidate' })

    // Same agent with different model is allowed.
    expect(selectExecutor(stepWith({ review_of: ['fix'] }), completed, identities, [claudeOpus, claudeSonnet])).toEqual({
      ok: true,
      candidate: claudeSonnet,
    })

    // Different agent with same provider & model is allowed.
    const fixByClaudeSonnet = new Map<number, Identity>([
      [1, { agent: 'claude', route: { provider: 'anthropic', model: 'sonnet' } }],
    ])
    expect(selectExecutor(stepWith({ review_of: ['fix'] }), completed, fixByClaudeSonnet, [claudeSonnet, codexSonnet])).toEqual({
      ok: true,
      candidate: codexSonnet,
    })
  })

  it('excludes all review_of targets and distinguishes missing_review, no_candidate, and no_independent_candidate', () => {
    const completed = new Map<string, Report>([
      ['plan', { step: 'plan', round: 1 }],
      ['fix', { step: 'fix', round: 5 }],
    ])
    const identities = new Map<number, Identity>([
      [1, { agent: 'claude', route: { provider: 'anthropic', model: 'sonnet' } }],
      // Old round 2 identity must not satisfy current round 5 of `fix`.
      [2, { agent: 'codex', route: { provider: 'openai', model: 'o3' } }],
    ])

    // Missing current round identity after rework -> missing_review with exact step id.
    expect(selectExecutor(stepWith({ review_of: ['plan', 'fix'] }), completed, identities, [geminiPro])).toEqual({
      ok: false,
      reason: 'missing_review',
      step: 'fix',
    })

    // Missing completed step altogether -> missing_review even if candidates is empty.
    expect(selectExecutor(stepWith({ review_of: ['never-ran'] }), completed, identities, [])).toEqual({
      ok: false,
      reason: 'missing_review',
      step: 'never-ran',
    })

    // Empty candidates with satisfied review_of -> no_candidate.
    identities.set(5, { agent: 'claude', route: { provider: 'anthropic', model: 'opus' } })
    expect(selectExecutor(stepWith({ review_of: ['plan', 'fix'] }), completed, identities, [])).toEqual({
      ok: false,
      reason: 'no_candidate',
    })

    // Multiple review_of exclude union of identities.
    expect(selectExecutor(
      stepWith({ review_of: ['plan', 'fix'] }),
      completed,
      identities,
      [claudeSonnet, claudeOpus, geminiPro],
    )).toEqual({ ok: true, candidate: geminiPro })

    expect(selectExecutor(
      stepWith({ review_of: ['plan', 'fix'] }),
      completed,
      identities,
      [claudeSonnet, claudeOpus],
    )).toEqual({ ok: false, reason: 'no_independent_candidate' })
  })
})
