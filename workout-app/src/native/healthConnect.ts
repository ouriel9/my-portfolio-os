/**
 * Bridge to the local Android plugin `HealthConnect` (Kotlin,
 * android/app/src/main/java/app/forma/training/health/HealthConnectPlugin.kt; V3-SPEC §7.5,
 * docs/V3-CONTRACTS.md "Garmin 2a"). Read only: it reads what Garmin Connect wrote to Health Connect
 * (exercise sessions, heart rate, resting heart rate, calories, distance, speed) and never writes.
 *
 * `getHealthConnect()` returns:
 *  - the plugin in the Android app;
 *  - an e2e stand-in when a test installed one on `window.__spotterHealthConnect` (web builds only:
 *    the native plugin always wins);
 *  - otherwise a typed no-op whose status is 'unavailable' (web, iOS, unit tests).
 *
 * Every method rejects with `HealthConnectError` (`code`): UNAVAILABLE, PERMISSION, RATE_LIMITED, IO,
 * INVALID_ARGUMENT or FAILED.
 */
import { Capacitor, registerPlugin } from '@capacitor/core'

/** The read permissions, by the plugin's short names (HealthConnectRules.PERMISSIONS). */
export type HcPermission = 'exercise' | 'heartRate' | 'totalCalories' | 'activeCalories' | 'distance' | 'speed' | 'restingHeartRate' | 'history'

/** What the import cannot work without. The rest only add detail (heart rate, kcal…). */
export const HC_REQUIRED: readonly HcPermission[] = ['exercise']
/** Every record read the import uses (the permission screen asks for all of them). */
export const HC_READS: readonly HcPermission[] = ['exercise', 'heartRate', 'totalCalories', 'activeCalories', 'distance', 'speed', 'restingHeartRate']

export type HcSdkStatus = 'available' | 'update-required' | 'unavailable'

/** Android 14 (API 34): Health Connect is part of the system, and Garmin Connect shares with it (§7.5). */
export const BUILT_IN_HC_SDK = 34

export interface HcStatus {
  /** Health Connect's SDK status on this phone. */
  sdk: HcSdkStatus
  /** True only in the Android app (or an e2e stand-in). */
  native: boolean
  /** Android API level (null off Android). */
  androidSdk: number | null
  /** Android 14+: Health Connect is part of the system. */
  builtIn: boolean
  /** The Health Connect app is installed (always true when built in). */
  providerInstalled: boolean
  /** Garmin Connect is installed. */
  garminInstalled: boolean
  /** The provider offers READ_HEALTH_DATA_HISTORY (reads older than 30 days). */
  historyAvailable: boolean
  granted: HcPermission[]
  /** Set when the status read itself failed (the error code). */
  error?: string
}

/** One segment of an exercise session (`ExerciseSegment`): 39 pause, 44 rest, … */
export interface HcSegment {
  start: number
  end: number
  type: number
}

/** A Garmin exercise session (`ExerciseSessionRecord`). Times are epoch ms. */
export interface HcSession {
  /** `metadata.id`: the dedupe key is `hc:<id>`. */
  id: string
  start: number
  end: number
  /** `EXERCISE_TYPE_*` (56 running, 76 tennis…). */
  type: number
  title?: string
  /** The data origin's package (always Garmin Connect's: the plugin filters). */
  origin: string
  /** `metadata.lastModifiedTime`. */
  modified: number
  zoneOffsetSec?: number
  segments: HcSegment[]
  /** Number of laps (not read further in v3). */
  laps: number
}

export interface HcChanges {
  upserts: HcSession[]
  /** Record ids deleted in Health Connect (any record type the token covers). */
  deletions: string[]
  /** The token to use next (missing when `expired`). */
  nextToken?: string
  hasMore: boolean
  /** The token expired or is unknown: re-read by time range and take a fresh token (§7.5). */
  expired: boolean
}

export interface HcDetails {
  /** Garmin's heart-rate readings in the range, sorted, plausible values only. */
  hr: { t: number[]; bpm: number[] }
  /** Total kcal as Garmin reports it (resting included; made active on read, X4). */
  kcalTotal?: number
  kcalActive?: number
  distanceM?: number
  speedMps?: number
  /**
   * Garmin's resting heart rate nearest the session (one a day, within 7 days), plausible values only
   * (25–120 bpm). Missing without the resting heart-rate read or a reading near enough.
   */
  restingBpm?: number
}

export type HcOpenTarget = 'settings' | 'store' | 'garmin'

/** The plugin's methods (HealthConnectPlugin.kt). */
export interface HealthConnectApi {
  getStatus(): Promise<HcStatus>
  /** Opens Health Connect's permission screen for every read (and the history read when offered). */
  requestAccess(options?: { history?: boolean }): Promise<{ granted: HcPermission[] }>
  open(options: { target: HcOpenTarget }): Promise<{ opened: boolean }>
  getChangesToken(): Promise<{ token: string }>
  getChanges(options: { token: string }): Promise<HcChanges>
  /** Garmin's sessions overlapping [start, end], oldest first, one page (100). */
  readSessions(options: { start: number; end: number; pageToken?: string }): Promise<{ sessions: HcSession[]; pageToken?: string }>
  readDetails(options: { start: number; end: number }): Promise<HcDetails>
}

export type HealthConnectErrorCode = 'UNAVAILABLE' | 'PERMISSION' | 'RATE_LIMITED' | 'IO' | 'INVALID_ARGUMENT' | 'FAILED'

export class HealthConnectError extends Error {
  constructor(
    public code: HealthConnectErrorCode,
    message?: string,
  ) {
    super(message ?? code)
  }
}

const CODES: readonly HealthConnectErrorCode[] = ['UNAVAILABLE', 'PERMISSION', 'RATE_LIMITED', 'IO', 'INVALID_ARGUMENT', 'FAILED']

/** A Capacitor rejection (or anything thrown) as a HealthConnectError. */
export function toHealthConnectError(e: unknown): HealthConnectError {
  if (e instanceof HealthConnectError) return e
  const code = (e as { code?: unknown })?.code
  const message = (e as { message?: unknown })?.message
  return new HealthConnectError(
    typeof code === 'string' && (CODES as readonly string[]).includes(code) ? (code as HealthConnectErrorCode) : 'FAILED',
    typeof message === 'string' ? message : undefined,
  )
}

/* ───────────────────────── Implementations ───────────────────────── */

const unavailable = (): Promise<never> => Promise.reject(new HealthConnectError('UNAVAILABLE'))

/** Web, iOS and unit tests: no Health Connect. */
export const webHealthConnect: HealthConnectApi = {
  getStatus: async () => ({
    sdk: 'unavailable',
    native: false,
    androidSdk: null,
    builtIn: false,
    providerInstalled: false,
    garminInstalled: false,
    historyAvailable: false,
    granted: [],
  }),
  requestAccess: unavailable,
  open: async () => ({ opened: false }),
  getChangesToken: unavailable,
  getChanges: unavailable,
  readSessions: unavailable,
  readDetails: unavailable,
}

const PERMISSIONS: readonly HcPermission[] = ['exercise', 'heartRate', 'totalCalories', 'activeCalories', 'distance', 'speed', 'restingHeartRate', 'history']
const num = (v: unknown): number | undefined => (typeof v === 'number' && Number.isFinite(v) ? v : undefined)

/** The plugin's status, with every field checked (a missing one reads as "no"). */
export function normalizeStatus(raw: Partial<Record<keyof HcStatus, unknown>> | null | undefined, native: boolean): HcStatus {
  const r = raw ?? {}
  const sdk = r.sdk === 'available' || r.sdk === 'update-required' ? r.sdk : 'unavailable'
  return {
    sdk,
    native,
    androidSdk: num(r.androidSdk) ?? null,
    builtIn: r.builtIn === true,
    providerInstalled: r.providerInstalled === true,
    garminInstalled: r.garminInstalled === true,
    historyAvailable: r.historyAvailable === true,
    granted: Array.isArray(r.granted) ? r.granted.filter((p): p is HcPermission => (PERMISSIONS as readonly unknown[]).includes(p)) : [],
    ...(typeof r.error === 'string' ? { error: r.error } : {}),
  }
}

/** Wraps a plugin (native or a test stand-in): checked results, typed errors. */
function wrap(p: HealthConnectApi, native: boolean): HealthConnectApi {
  const call = async <T>(f: () => Promise<T>): Promise<T> => {
    try {
      return await f()
    } catch (e) {
      throw toHealthConnectError(e)
    }
  }
  return {
    getStatus: () => call(async () => normalizeStatus((await p.getStatus()) as Partial<Record<keyof HcStatus, unknown>>, native)),
    requestAccess: (o) =>
      call(async () => {
        const r = await p.requestAccess(o ?? {})
        return { granted: normalizeStatus({ granted: r?.granted }, native).granted }
      }),
    open: (o) => call(async () => ({ opened: (await p.open(o))?.opened === true })),
    getChangesToken: () => call(() => p.getChangesToken()),
    getChanges: (o) =>
      call(async () => {
        const r = await p.getChanges(o)
        return {
          upserts: Array.isArray(r?.upserts) ? r.upserts : [],
          deletions: Array.isArray(r?.deletions) ? r.deletions.filter((x): x is string => typeof x === 'string') : [],
          ...(typeof r?.nextToken === 'string' && r.nextToken ? { nextToken: r.nextToken } : {}),
          hasMore: r?.hasMore === true,
          expired: r?.expired === true,
        }
      }),
    readSessions: (o) =>
      call(async () => {
        const r = await p.readSessions(o)
        return { sessions: Array.isArray(r?.sessions) ? r.sessions : [], ...(r?.pageToken ? { pageToken: r.pageToken } : {}) }
      }),
    readDetails: (o) =>
      call(async () => {
        const r = await p.readDetails(o)
        const t = Array.isArray(r?.hr?.t) ? r.hr.t : []
        const bpm = Array.isArray(r?.hr?.bpm) ? r.hr.bpm : []
        const n = Math.min(t.length, bpm.length)
        return {
          hr: { t: t.slice(0, n), bpm: bpm.slice(0, n) },
          ...(num(r?.kcalTotal) != null ? { kcalTotal: r.kcalTotal } : {}),
          ...(num(r?.kcalActive) != null ? { kcalActive: r.kcalActive } : {}),
          ...(num(r?.distanceM) != null ? { distanceM: r.distanceM } : {}),
          ...(num(r?.speedMps) != null ? { speedMps: r.speedMps } : {}),
          ...(num(r?.restingBpm) != null ? { restingBpm: r.restingBpm } : {}),
        }
      }),
  }
}

/** The e2e stand-in a Playwright test can install before the app loads (never used natively). */
declare global {
  interface Window {
    __spotterHealthConnect?: HealthConnectApi
  }
}

let cached: HealthConnectApi | null = null
let cachedFrom: unknown = null

function isNative(): boolean {
  try {
    return Capacitor.isNativePlatform() && Capacitor.isPluginAvailable('HealthConnect')
  } catch {
    return false
  }
}

/** The Health Connect bridge for this platform (see the file comment). */
export function getHealthConnect(): HealthConnectApi {
  if (isNative()) {
    if (!cached || cachedFrom !== 'native') {
      cached = wrap(registerPlugin<HealthConnectApi>('HealthConnect'), true)
      cachedFrom = 'native'
    }
    return cached
  }
  const stand = typeof window !== 'undefined' ? window.__spotterHealthConnect : undefined
  if (stand) {
    if (cachedFrom !== stand) {
      cached = wrap(stand, true)
      cachedFrom = stand
    }
    return cached!
  }
  return webHealthConnect
}
