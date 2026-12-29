import { describe, expect, it, vi } from 'vitest'
import type { Assignment, Executor, Ticket } from '../src/core/index.ts'
import { DispatchingExecutor } from '../src/executor/dispatching.ts'
import { feishu, startRuntime } from './fixtures/host.ts'

function fakeExecutor() {
  const startCalls: unknown[] = []
  const deliverCalls: unknown[] = []
  const stopCalls: unknown[] = []
  const executor: Executor & {
    start: ReturnType<typeof vi.fn>
    deliver: ReturnType<typeof vi.fn>
    stop: ReturnType<typeof vi.fn>
    startThis: unknown[]
    deliverThis: unknown[]
    stopThis: unknown[]
  } = {
    startThis: startCalls,
    deliverThis: deliverCalls,
    stopThis: stopCalls,
    start: vi.fn(function (this: unknown) { startCalls.push(this) }),
    deliver: vi.fn(function (this: unknown) { deliverCalls.push(this) }),
    stop: vi.fn(function (this: unknown) { stopCalls.push(this) }),
  }
  return executor
}

const ticket = (id: string) => ({ id }) as unknown as Ticket
const assignment = (id: string) => ({ id }) as unknown as Assignment

describe('DispatchingExecutor', () => {
  it('delegates all commands to the default executor when no workflow branch is configured', () => {
    const dsh = fakeExecutor()
    const dispatcher = new DispatchingExecutor(dsh)
    const t = ticket('t-1')
    const a = assignment('a-1')

    dispatcher.start(t, a)
    dispatcher.deliver(t, a)
    dispatcher.stop(t, a, 'done')

    expect(dsh.start).toHaveBeenCalledTimes(1)
    expect(dsh.deliver).toHaveBeenCalledTimes(1)
    expect(dsh.stop).toHaveBeenCalledTimes(1)
    expect(dsh.start.mock.calls[0]![0]).toBe(t)
    expect(dsh.start.mock.calls[0]![1]).toBe(a)
    expect(dsh.deliver.mock.calls[0]![0]).toBe(t)
    expect(dsh.deliver.mock.calls[0]![1]).toBe(a)
    expect(dsh.stop.mock.calls[0]![0]).toBe(t)
    expect(dsh.stop.mock.calls[0]![1]).toBe(a)
    expect(dsh.stop.mock.calls[0]![2]).toBe('done')
    expect(dsh.startThis[0]).toBe(dsh)
    expect(dsh.deliverThis[0]).toBe(dsh)
    expect(dsh.stopThis[0]).toBe(dsh)
  })

  it('routes matching, non-matching, interleaved, unstarted, and retried assignments to exactly one target', () => {
    const dsh = fakeExecutor()
    const wf = fakeExecutor()
    const order: string[] = []
    dsh.start.mockImplementation(function (this: unknown, t: Ticket, a: Assignment) {
      dsh.startThis.push(this)
      order.push(`dsh.start:${t.id}:${a.id}`)
    })
    dsh.stop.mockImplementation(function (this: unknown, t: Ticket, a: Assignment, reason: string) {
      dsh.stopThis.push(this)
      order.push(`dsh.stop:${t.id}:${a.id}:${reason}`)
    })
    wf.start.mockImplementation(function (this: unknown, t: Ticket, a: Assignment) {
      wf.startThis.push(this)
      order.push(`wf.start:${t.id}:${a.id}`)
    })
    wf.deliver.mockImplementation(function (this: unknown, t: Ticket, a: Assignment) {
      wf.deliverThis.push(this)
      order.push(`wf.deliver:${t.id}:${a.id}`)
    })
    wf.stop.mockImplementation(function (this: unknown, t: Ticket, a: Assignment, reason: string) {
      wf.stopThis.push(this)
      order.push(`wf.stop:${t.id}:${a.id}:${reason}`)
    })

    const dispatcher = new DispatchingExecutor(dsh, {
      executor: wf,
      matches: (ticketId, assignmentId) => ticketId === 't-wf' || assignmentId === 'a-wf-retry',
    })

    const tDsh = ticket('t-dsh')
    const tWf = ticket('t-wf')
    const a1 = assignment('a-1')
    const aOld = assignment('a-old')
    const aNew = assignment('a-wf-retry')

    // Deliver & stop without prior start (restart/recovery path).
    dispatcher.deliver(tWf, a1)
    dispatcher.stop(tWf, a1, 'recovered')
    expect(dsh.deliver).not.toHaveBeenCalled()
    expect(dsh.stop).not.toHaveBeenCalled()

    // Interleaved tickets.
    dispatcher.start(tDsh, aOld)
    dispatcher.start(tWf, a1)

    // Retry: old assignment stops on dsh, new assignment starts on workflow branch.
    dispatcher.stop(tDsh, aOld, 'retry')
    dispatcher.start(tDsh, aNew)

    expect(order).toEqual([
      'wf.deliver:t-wf:a-1',
      'wf.stop:t-wf:a-1:recovered',
      'dsh.start:t-dsh:a-old',
      'wf.start:t-wf:a-1',
      'dsh.stop:t-dsh:a-old:retry',
      'wf.start:t-dsh:a-wf-retry',
    ])
    expect(wf.deliverThis[0]).toBe(wf)
    expect(wf.stopThis[0]).toBe(wf)
    expect(dsh.startThis[0]).toBe(dsh)
  })

  it('rethrows synchronous delegate errors verbatim without fallback', () => {
    const dsh = fakeExecutor()
    const wf = fakeExecutor()
    const boom = new Error('delegate failed')
    wf.start.mockImplementation(() => { throw boom })

    const dispatcher = new DispatchingExecutor(dsh, {
      executor: wf,
      matches: ticketId => ticketId === 't-wf',
    })

    let caught: unknown
    try {
      dispatcher.start(ticket('t-wf'), assignment('a-1'))
    } catch (error) {
      caught = error
    }
    expect(caught).toBe(boom)
    expect(wf.start).toHaveBeenCalledTimes(1)
    expect(dsh.start).not.toHaveBeenCalled()
  })

  it('wires Runtime Engine through DispatchingExecutor with default DshExecutor passthrough', async () => {
    const startSpy = vi.spyOn(DispatchingExecutor.prototype, 'start')
    const deliverSpy = vi.spyOn(DispatchingExecutor.prototype, 'deliver')
    const stopSpy = vi.spyOn(DispatchingExecutor.prototype, 'stop')
    const host = await startRuntime()
    try {
      const { ticket: accepted, sessionId } = await host.acceptedTicket(feishu('1', '@bot fix login button'))
      expect(startSpy).toHaveBeenCalledTimes(1)
      expect(startSpy.mock.calls[0]![0].id).toBe(accepted.id)

      const workerSessions = [...host.agents.keys()].filter(id => id.startsWith('worker-'))
      expect(workerSessions).toEqual([sessionId])

      const firstDeliveries = host.deliveries.mock.calls.map(([call]) => call).filter(call => call.sessionId === sessionId)
      expect(firstDeliveries.map(call => call.mode)).toEqual(['queue'])

      // Follow-up human message on the same thread steers the existing worker through DispatchingExecutor.deliver.
      host.runtime.receive(feishu('2', 'also align the icon', { mentions: [], root_id: 'om_1', parent_id: 'om_1' }))
      await host.runtime.idle()
      expect(deliverSpy).toHaveBeenCalledTimes(1)
      expect(deliverSpy.mock.calls[0]![0].id).toBe(accepted.id)

      const allDeliveries = host.deliveries.mock.calls.map(([call]) => call).filter(call => call.sessionId === sessionId)
      expect(allDeliveries.map(call => call.mode)).toEqual(['queue', 'steer'])

      // Stopping the ticket routes through DispatchingExecutor.stop.
      host.runtime.engine.stopTicket(accepted.id, 'cancelled in test')
      await host.runtime.idle()
      expect(stopSpy).toHaveBeenCalledTimes(1)
      expect(stopSpy.mock.calls[0]![0].id).toBe(accepted.id)
      expect(stopSpy.mock.calls[0]![2]).toBe('cancelled in test')
    } finally {
      startSpy.mockRestore()
      deliverSpy.mockRestore()
      stopSpy.mockRestore()
      await host.stop()
    }
  })
})
