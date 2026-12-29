/** Resolves and seeds per-role default models on newly created sessions without mutating the global DSH default. */
import type { Context } from '@deepseek-ai/cordis'
import type { Agent, ModelSelection } from '@deepseek-ai/dsh-agent'
import { ReasoningEffortId } from '@deepseek-ai/dsh-llm'
import type { RoleModel } from '../policy.ts'

export interface InitializeRoleModelOptions {
  /** Pre-resolved selection to share with the caller without resolving twice. */
  resolved?: ModelSelection
  /** When true (workflow step sessions), do not overwrite an existing/manual selection and refuse requests if it diverges from the bound identity. */
  enforceIdentity?: boolean
}

/** Read a session's latest durable model selection, preferring the newest `model/selection` event over `requestHeader()`. */
export function sessionModelSelection(agent: Agent): ModelSelection | undefined {
  const events = agent.session.snapshotEvents()
  for (let i = events.length - 1; i >= 0; i--) {
    const event = events[i]!
    if (event.type === 'model/selection') return event.data as ModelSelection
  }
  return agent.session.requestHeader()?.config
}

/** Compare two model selections on provider, model, and optional reasoning effort. */
export function sameModelSelection(a: Pick<ModelSelection, 'provider' | 'model' | 'reasoningEffort'>,
  b: Pick<ModelSelection, 'provider' | 'model' | 'reasoningEffort'>): boolean {
  return a.provider === b.provider && a.model === b.model
    && (a.reasoningEffort ?? undefined) === (b.reasoningEffort ?? undefined)
}

function modelMismatchError(actual: Pick<ModelSelection, 'provider' | 'model' | 'reasoningEffort'>,
  expected: Pick<ModelSelection, 'provider' | 'model' | 'reasoningEffort'>): Error {
  const fmt = (m: Pick<ModelSelection, 'provider' | 'model' | 'reasoningEffort'>) =>
    `${m.provider}/${m.model}${m.reasoningEffort ? ` (${m.reasoningEffort})` : ''}`
  return new Error(`Workflow step model mismatch: session selected ${fmt(actual)}, expected bound identity ${fmt(expected)}; re-select ${fmt(expected)} before continuing`)
}

/** Agents that already have an identity-enforcement `agent/request` hook attached, preventing duplicates across repeated `ensure()` calls. */
const enforcedAgents = new WeakSet<Agent>()

/** Resolve a configured route through the live provider; catalog membership is not a restriction. */
export async function resolveRoleModel(ctx: Context, model: RoleModel): Promise<ModelSelection> {
  const value = await ctx.llm.resolveCallConfig({ provider: model.provider, model: model.model,
    ...(model.reasoningEffort ? { reasoningEffort: ReasoningEffortId(model.reasoningEffort) } : {}) })
  return { provider: value.provider, model: value.model, ...(value.reasoningEffort ? { reasoningEffort: value.reasoningEffort } : {}) }
}

/** Seed a role's configured model onto a brand-new session before its first request, leaving later manual or durable selections intact. */
export async function initializeRoleModel(ctx: Context, agent: Agent, model: RoleModel | null,
  options: InitializeRoleModelOptions = {}): Promise<void> {
  if (!model && !options.resolved) return
  const existing = sessionModelSelection(agent)
  if (existing) {
    if (options.enforceIdentity) {
      const expected = options.resolved ?? await resolveRoleModel(ctx, model!)
      if (!sameModelSelection(existing, expected)) throw modelMismatchError(existing, expected)
      if (!enforcedAgents.has(agent)) {
        enforcedAgents.add(agent)
        agent.ctx.effect(() => {
          const dispose = agent.ctx.on('agent/request', async (_payload, next) => {
            const result = await next()
            if (!sameModelSelection(result, expected)) throw modelMismatchError(result, expected)
            return result
          }, { prepend: true })
          return () => { enforcedAgents.delete(agent); dispose() }
        })
      }
    }
    return
  }
  const selected = options.resolved ?? await resolveRoleModel(ctx, model!)
  // Avoid selectModel because it mutates the global DSH default; inject the selection for the initial request only.
  agent.session.append('model/selection', selected)
  let initial = true
  let assembled: ModelSelection | undefined
  if (options.enforceIdentity) enforcedAgents.add(agent)
  agent.ctx.effect(() => {
    const disposers = [
      agent.ctx.on('system-prompt/assemble', async (_assembly, _context, next) => {
        const selection = initial ? selected : undefined
        const result = await next()
        assembled = selection
        return selection ? { ...result, variables: { ...result.variables, provider: selection.provider, model: selection.model } } : result
      }, { prepend: true }),
      agent.ctx.on('agent/request', async (_payload, next) => {
        const result = await next()
        if (assembled) {
          const { reasoningEffort: _inherited, ...rest } = result
          return { ...rest, ...assembled }
        }
        if (options.enforceIdentity && !sameModelSelection(result, selected)) {
          throw modelMismatchError(result, selected)
        }
        return result
      }, { prepend: true }),
      ctx.on('session/event', (session, event) => {
        if (session === agent.session && (event.type === 'request/header' || event.type === 'model/selection')) initial = false
      }),
    ]
    return () => {
      if (options.enforceIdentity) enforcedAgents.delete(agent)
      disposers.forEach(dispose => dispose())
    }
  })
  await ctx.sessionPersistence.flush()
}
