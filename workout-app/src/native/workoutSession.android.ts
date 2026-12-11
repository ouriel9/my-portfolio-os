/**
 * Android implementation of the live-workout session bridge (contract: WorkoutSessionBridge in
 * ./workoutSession.ts; native side: android/app/src/main/java/app/forma/training/WorkoutSession*.java,
 * notes: docs/NATIVE-V2.md).
 *
 * `getWorkoutSession()` installs it on first use when the app runs on Android with the
 * 'WorkoutSession' plugin registered; everywhere else the web no-op stays. Everything the plugin
 * returns is parsed defensively: a malformed command is dropped, an unknown status reads as
 * 'unavailable', and the read-only calls never reject.
 */
import { Capacitor, registerPlugin, type PluginListenerHandle } from '@capacitor/core'
import type { NativeCommand, NativeCommandName } from '@/features/focus/machine'
import type {
  GarminStatus,
  LiveCard,
  RestoredSession,
  SessionPlan,
  SessionSnapshot,
  StopReason,
  WorkoutSessionBridge,
  WorkoutSessionEventPayload,
  WorkoutSessionListener,
  WorkoutSessionPermissions,
} from './workoutSession'

/** The Capacitor plugin as WorkoutSessionPlugin.java exposes it. */
export interface WorkoutSessionPlugin {
  start(options: { plan: SessionPlan; snapshot: SessionSnapshot }): Promise<{ accepted?: boolean }>
  /**
   * accepted: false = ignored. needsStart: true = there is no session to update (native dropped it
   * after 3 h without a touch, e.g. a focus page left open): start() it again.
   */
  update(options: { snapshot: SessionSnapshot }): Promise<{ accepted?: boolean; needsStart?: boolean }>
  /** v3: `reason` → the watch's idle ls / le; `nativeSeq` acknowledges the queue (contract §10.3). */
  stop(options?: { reason?: StopReason; nativeSeq?: number }): Promise<void>
  /** Commands not handed to this JS context yet; they stay queued natively until a snapshot's nativeSeq covers them. */
  drainEvents(): Promise<{ commands?: unknown }>
  setMediaControl(options: { enabled: boolean }): Promise<void>
  setGarminEnabled(options: { enabled: boolean }): Promise<void>
  getGarminStatus(): Promise<unknown>
  openGarminApp(): Promise<void>
  checkPermissions(): Promise<unknown>
  requestPermissions(): Promise<unknown>
  addListener(event: 'event', cb: (data: { commands?: unknown }) => void): Promise<PluginListenerHandle>
  /* ── v3 (V3-WORKOUT-UX §6.2) ── */
  refreshCard(): Promise<{ liveCard?: unknown }>
  openPromotionSettings(): Promise<{ opened?: boolean }>
  openSettings(): Promise<{ opened?: boolean }>
  /** { active, pendingSave, sessionId?, plan?, snapshot?, commands?, savedAt? } (contract §10.3). */
  restore(): Promise<unknown>
  addListener(event: 'card', cb: (data: { liveCard?: unknown }) => void): Promise<PluginListenerHandle>
}

const COMMANDS: ReadonlySet<string> = new Set<NativeCommandName>([
  'start',
  'finish',
  'undo',
  'reps',
  'weight',
  'adjustRest',
  'endRest',
  'skipSet',
  'skipExercise',
  'end',
  'log',
  'next',
  // Phase 4, auto pace (V3-CONTRACTS §14.2).
  'pause',
  'resume',
  'setHold',
  'autoEnd',
  'autoStart',
])
const SOURCES: ReadonlySet<string> = new Set<NativeCommand['source']>(['notification', 'media', 'watch'])

const isRecord = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v)
const finite = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)

/** Valid commands only, oldest first, one per seq. */
export function parseCommands(raw: unknown): NativeCommand[] {
  if (!Array.isArray(raw)) return []
  const bySeq = new Map<number, NativeCommand>()
  for (const item of raw) {
    if (!isRecord(item)) continue
    const { c, v, at, seq, source } = item
    if (typeof c !== 'string' || !COMMANDS.has(c) || !finite(seq) || seq <= 0 || !finite(at)) continue
    const cmd: NativeCommand = {
      c: c as NativeCommandName,
      at,
      seq,
      source: typeof source === 'string' && SOURCES.has(source) ? (source as NativeCommand['source']) : 'notification',
    }
    if (finite(v)) cmd.v = v
    // v3: the set the surface showed, and the absolute reps / load of `log` / `next`.
    const { id, r, w } = item
    if (typeof id === 'string' && id) cmd.id = id
    if (finite(r)) cmd.r = r
    if (w === null || finite(w)) cmd.w = w
    if (item.ph === 'w' || item.ph === 'r') cmd.ph = item.ph
    // D38: the watch met the guards on its own screen (wg), and Cancel set undoes a start (uk).
    if (item.wg === 1) cmd.wg = 1
    if (item.uk === 'start') cmd.uk = 'start'
    // A v3 command without the set it names could act on whatever set is current: dropped.
    if ((c === 'log' || c === 'next' || c === 'setHold' || c === 'autoEnd' || c === 'autoStart') && cmd.id == null) continue
    if (c === 'next' && cmd.r === undefined && cmd.w === undefined) continue
    if (c === 'setHold' && cmd.v === undefined) continue
    if (!bySeq.has(seq)) bySeq.set(seq, cmd)
  }
  return [...bySeq.values()].sort((a, b) => a.seq - b.seq)
}

export function parseLiveCard(raw: unknown): LiveCard {
  return raw === 'promoted' || raw === 'classic' ? raw : 'none'
}

const isPlan = (v: unknown): v is SessionPlan => isRecord(v) && v.v === 1 && typeof v.sessionId === 'string' && Array.isArray(v.steps)
const isSnapshot = (v: unknown): v is SessionSnapshot => isRecord(v) && finite(v.rev) && typeof v.phase === 'string' && finite(v.stepIndex)

/** What native holds, parsed defensively (anything malformed reads as nothing held). */
export function parseRestored(raw: unknown): RestoredSession {
  const r = isRecord(raw) ? raw : {}
  const plan = isPlan(r.plan) ? r.plan : null
  const sessionId = typeof r.sessionId === 'string' && r.sessionId ? r.sessionId : (plan?.sessionId ?? null)
  return {
    active: r.active === true && plan != null,
    pendingSave: r.pendingSave === true && sessionId != null,
    sessionId,
    plan,
    snapshot: isSnapshot(r.snapshot) ? r.snapshot : null,
    commands: parseCommands(r.commands),
    savedAt: finite(r.savedAt) ? r.savedAt : null,
  }
}

export function parseGarminStatus(raw: unknown): GarminStatus {
  if (!isRecord(raw)) return { state: 'unavailable' }
  const device = typeof raw.device === 'string' && raw.device.trim() ? raw.device.trim() : 'Garmin'
  switch (raw.state) {
    case 'disabled':
      return { state: 'disabled' }
    case 'searching':
      return { state: 'searching' }
    case 'app-missing':
      return { state: 'app-missing', device }
    case 'connected':
      return { state: 'connected', device }
    default:
      return { state: 'unavailable' }
  }
}

export function parsePermissions(raw: unknown): WorkoutSessionPermissions {
  const r = isRecord(raw) ? raw : {}
  const n = r.notifications
  const notifications: WorkoutSessionPermissions['notifications'] =
    n === 'granted' ? 'granted' : n === 'prompt' || n === 'prompt-with-rationale' ? 'prompt' : 'denied'
  const p = r.promoted
  const promoted: NonNullable<WorkoutSessionPermissions['promoted']> = p === 'granted' ? 'granted' : p === 'denied' ? 'denied' : 'unsupported'
  return { notifications, promoted, liveCard: parseLiveCard(r.liveCard) }
}

export function createAndroidWorkoutSession(plugin: WorkoutSessionPlugin): WorkoutSessionBridge {
  /** The plan of the session JS started and has not stopped (focus calls start() only when it changes). */
  let plan: SessionPlan | null = null
  return {
    available: true,
    async start(p, snapshot) {
      plan = p
      await plugin.start({ plan: p, snapshot })
    },
    async update(snapshot) {
      const r: unknown = await plugin.update({ snapshot })
      // Native dropped the session (3 h without a touch, then e.g. the focus page that stayed open
      // is used again): without this, the notification and the watch would stay dark until the
      // plan changes at the next logged set.
      if (plan && isRecord(r) && r.accepted === false && r.needsStart === true) await plugin.start({ plan, snapshot })
    },
    async stop(opts) {
      plan = null // an update() still in flight must not start the ended workout again
      await plugin.stop(opts ? { ...(opts.reason ? { reason: opts.reason } : {}), ...(opts.nativeSeq != null ? { nativeSeq: opts.nativeSeq } : {}) } : undefined)
    },
    async drainEvents() {
      try {
        const r = await plugin.drainEvents()
        return parseCommands(isRecord(r) ? r.commands : null)
      } catch {
        return []
      }
    },
    async addListener(_event, cb): Promise<WorkoutSessionListener> {
      const handle = await plugin.addListener('event', (data) => {
        const payload: WorkoutSessionEventPayload = { commands: parseCommands(isRecord(data) ? data.commands : null) }
        cb(payload)
      })
      return {
        async remove() {
          await handle.remove()
        },
      }
    },
    async setMediaControl(enabled) {
      await plugin.setMediaControl({ enabled })
    },
    async setGarminEnabled(enabled) {
      await plugin.setGarminEnabled({ enabled })
    },
    async getGarminStatus() {
      try {
        return parseGarminStatus(await plugin.getGarminStatus())
      } catch {
        return { state: 'unavailable' }
      }
    },
    async openGarminApp() {
      await plugin.openGarminApp()
    },
    async requestPermissions() {
      try {
        return parsePermissions(await plugin.requestPermissions())
      } catch {
        return { notifications: 'denied', promoted: 'unsupported', liveCard: 'none' }
      }
    },
    async refreshCard() {
      try {
        const r: unknown = await plugin.refreshCard()
        return { liveCard: parseLiveCard(isRecord(r) ? r.liveCard : null) }
      } catch {
        return { liveCard: 'none' } // an older native build
      }
    },
    async openPromotionSettings() {
      try {
        const r: unknown = await plugin.openPromotionSettings()
        return { opened: isRecord(r) && r.opened === true }
      } catch {
        return { opened: false }
      }
    },
    async openSettings() {
      try {
        const r: unknown = await plugin.openSettings()
        return { opened: isRecord(r) && r.opened === true }
      } catch {
        return { opened: false }
      }
    },
    async restore() {
      try {
        return parseRestored(await plugin.restore())
      } catch {
        return parseRestored(null)
      }
    },
    async addCardListener(cb): Promise<WorkoutSessionListener> {
      const handle = await plugin.addListener('card', (data) => cb({ liveCard: parseLiveCard(isRecord(data) ? data.liveCard : null) }))
      return {
        async remove() {
          await handle.remove()
        },
      }
    },
  }
}

/** The Android bridge when this is the Android app with the plugin registered, else null. */
export function detectAndroidWorkoutSession(): WorkoutSessionBridge | null {
  try {
    if (Capacitor.getPlatform() !== 'android' || !Capacitor.isPluginAvailable('WorkoutSession')) return null
    return createAndroidWorkoutSession(registerPlugin<WorkoutSessionPlugin>('WorkoutSession'))
  } catch {
    return null
  }
}
