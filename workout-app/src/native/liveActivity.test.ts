import { afterEach, describe, expect, it, vi } from 'vitest'
import pluginJava from '../../android/app/src/main/java/app/forma/training/WorkoutSessionPlugin.java?raw'
import {
  createAndroidLiveActivity,
  detectAndroidLiveActivity,
  getLiveActivity,
  parseActivityCommands,
  setLiveActivity,
  webLiveActivity,
  type LiveActivityPlugin,
} from './liveActivity'

const args = { sid: 'a1', type: 'tennis', label: 'טניס · זוגות', startedAt: 1_000, pausedMs: 0, checkAt: 5_000 }

function mockPlugin(over: Partial<LiveActivityPlugin> = {}) {
  const listeners: Array<(d: { commands?: unknown }) => void> = []
  const remove = vi.fn(async () => {})
  const plugin: LiveActivityPlugin = {
    activityStart: vi.fn(async () => {}),
    activityUpdate: vi.fn(async () => {}),
    activityStop: vi.fn(async () => {}),
    activityDrain: vi.fn(async () => ({ commands: [] })),
    addListener: vi.fn(async (_e: 'activity', cb: (d: { commands?: unknown }) => void) => {
      listeners.push(cb)
      return { remove }
    }),
    ...over,
  }
  return { plugin, listeners, remove }
}

describe('parseActivityCommands', () => {
  it('keeps pause / resume presses with a session id and a time, in order', () => {
    expect(
      parseActivityCommands([
        { sid: 'a1', c: 'pause', at: 10 },
        { sid: 'a1', c: 'resume', at: 20 },
        { sid: 'a1', c: 'end', at: 30 }, // not a press the card queues
        { sid: '', c: 'pause', at: 40 },
        { sid: 'a1', c: 'pause', at: Number.NaN },
        { c: 'pause', at: 50 },
        null,
        'pause',
      ]),
    ).toEqual([
      { sid: 'a1', c: 'pause', at: 10 },
      { sid: 'a1', c: 'resume', at: 20 },
    ])
    expect(parseActivityCommands(undefined)).toEqual([])
    expect(parseActivityCommands({ sid: 'a1', c: 'pause', at: 1 })).toEqual([])
  })
})

describe('createAndroidLiveActivity', () => {
  it('forwards start / update / stop with the plugin names and no undefined keys', async () => {
    const { plugin } = mockPlugin()
    const la = createAndroidLiveActivity(plugin)
    expect(la.available).toBe(true)
    await la.start({ ...args, pausedAt: undefined, locale: 'he' })
    await la.update({ sid: 'a1', pausedAt: 3_000, label: undefined })
    await la.stop('a1')
    expect(plugin.activityStart).toHaveBeenCalledWith({ ...args, locale: 'he' })
    expect(plugin.activityUpdate).toHaveBeenCalledWith({ sid: 'a1', pausedAt: 3_000 })
    expect(plugin.activityStop).toHaveBeenCalledWith({ sid: 'a1' })
  })

  it('never rejects (an older native build has no live-activity methods)', async () => {
    const gone = () => vi.fn(async () => Promise.reject(new Error('UNIMPLEMENTED')))
    const { plugin } = mockPlugin({ activityStart: gone(), activityUpdate: gone(), activityStop: gone(), activityDrain: gone(), addListener: gone() })
    const la = createAndroidLiveActivity(plugin)
    await expect(la.start(args)).resolves.toBeUndefined()
    await expect(la.update({ sid: 'a1' })).resolves.toBeUndefined()
    await expect(la.stop('a1')).resolves.toBeUndefined()
    expect(await la.drain()).toEqual([])
    const h = await la.addListener(() => undefined)
    await expect(h.remove()).resolves.toBeUndefined()
  })

  it('drains and listens through the parser', async () => {
    const { plugin, listeners, remove } = mockPlugin({
      activityDrain: vi.fn(async () => ({ commands: [{ sid: 'a1', c: 'pause', at: 5 }, { bogus: 1 }] })),
    })
    const la = createAndroidLiveActivity(plugin)
    expect(await la.drain()).toEqual([{ sid: 'a1', c: 'pause', at: 5 }])
    const seen: unknown[] = []
    const h = await la.addListener((c) => seen.push(c))
    listeners[0]({ commands: [{ sid: 'a1', c: 'resume', at: 9 }] })
    listeners[0]({})
    expect(seen).toEqual([[{ sid: 'a1', c: 'resume', at: 9 }], []])
    await h.remove()
    expect(remove).toHaveBeenCalled()
    const odd = mockPlugin({ activityDrain: vi.fn(async () => null as unknown as { commands?: unknown }) })
    expect(await createAndroidLiveActivity(odd.plugin).drain()).toEqual([])
  })
})

describe('installation', () => {
  afterEach(() => setLiveActivity(null))

  it('is the web no-op outside the Android app', async () => {
    expect(detectAndroidLiveActivity()).toBeNull()
    const la = getLiveActivity()
    expect(la).toBe(webLiveActivity)
    expect(la.available).toBe(false)
    await la.start(args)
    expect(await la.drain()).toEqual([])
  })
})

describe('WorkoutSessionPlugin.java (contract §10.4)', () => {
  it('has every live-activity method or none of them yet', () => {
    // FOCUS-NATIVE lands these; a half-landed set would start a card it cannot stop.
    const code = pluginJava.replace(/\/\/[^\n]*|\/\*[\s\S]*?\*\//g, '')
    const methods = ['activityStart', 'activityUpdate', 'activityStop', 'activityDrain'] as const satisfies readonly Exclude<keyof LiveActivityPlugin, 'addListener'>[]
    const has = methods.map((m) => new RegExp(`@PluginMethod\\s+public void ${m}\\(PluginCall call\\)`).test(code))
    expect(has.every(Boolean) || !has.some(Boolean), `present: ${methods.filter((_, i) => has[i]).join(', ')}`).toBe(true)
    if (has.every(Boolean)) expect(code).toContain('"activity"')
  })
})
