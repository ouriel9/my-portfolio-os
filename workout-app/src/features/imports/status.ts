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
  /** Android 9–13 without the Health Connect app. */
  | 'not-installed'
  /** The Health Connect app needs an update. */
  | 'update'
  /** Health Connect cannot run on this phone (Android 8, a work profile). */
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
  // connect-client 1.1.0 reports "update required" on Android 9–13 both when the Health Connect app
  // is too old and when it is not installed at all; "unavailable" below Android 9 (or in a work
  // profile), where installing cannot help.
  if (status.sdk === 'update-required') return status.builtIn || status.providerInstalled ? 'update' : 'not-installed'
  if (status.sdk !== 'available') return 'unavailable'
  if (!status.granted.includes('exercise')) return 'not-connected'
  if (!cfg.enabled) return 'off'
  // A "no permission" error from an earlier run is stale once the workouts read is granted again.
  if (cursor?.lastError && cursor.lastError !== 'PERMISSION') return 'error'
  return 'connected'
}

/**
 * Garmin's sharing with Health Connect needs Android 14 (§7.5: the spec plans for 14+ only), so on
 * Android 13 or lower the screens point to the file route as well.
 */
export const isOldAndroid = (status: HcStatus | null) => !!status?.native && status.androidSdk != null && status.androidSdk < BUILT_IN_HC_SDK
