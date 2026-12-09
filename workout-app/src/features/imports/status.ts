/**
 * v3 (b, phase 2a): what the import screens say about Health Connect (V3-SPEC §10.2 row 22), as one
 * state the settings row and the imports page share.
 */
import { BUILT_IN_HC_SDK } from '@/native/healthConnect'
import type { HcImportCursor } from '@/core/importCursor'
import type { HealthConnectImport } from '@/core/types'
import type { HcStatus } from '@/native/healthConnect'

export type HcState =
  /** The first status read is still running. */
  | 'checking'
  /** Not the Android app (web, iOS). */
  | 'web'
  /** Android 13 or lower without the Health Connect app. */
  | 'not-installed'
  /** The Health Connect app needs an update. */
  | 'update'
  /** Health Connect cannot run on this phone. */
  | 'unavailable'
  /** The workouts read is not allowed (or was taken back). */
  | 'not-connected'
  /** Allowed, but the import is turned off in Spotter. */
  | 'off'
  /** On, and the last attempt failed. */
  | 'error'
  /** On and working. */
  | 'connected'

export function hcState(status: HcStatus | null, cfg: Pick<HealthConnectImport, 'enabled'>, cursor?: Pick<HcImportCursor, 'lastError'>): HcState {
  if (!status) return 'checking'
  if (!status.native) return 'web'
  if (status.sdk === 'update-required') return 'update'
  if (status.sdk !== 'available') return status.builtIn || status.providerInstalled ? 'unavailable' : 'not-installed'
  if (!status.granted.includes('exercise')) return 'not-connected'
  if (!cfg.enabled) return 'off'
  if (cursor?.lastError) return 'error'
  return 'connected'
}

/**
 * Garmin's sharing with Health Connect needs Android 14 (§7.5: the spec plans for 14+ only), so on
 * Android 13 or lower the screens point to the file route as well.
 */
export const isOldAndroid = (status: HcStatus | null) => !!status?.native && status.androidSdk != null && status.androidSdk < BUILT_IN_HC_SDK
