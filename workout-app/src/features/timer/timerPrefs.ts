/**
 * Timer-only preferences that are not (yet) part of `Settings` in src/core/types.ts.
 * Persisted to localStorage. `alertMode` also travels in the backup file (core/repo.ts
 * exportBackup / importBackup, optional `data.restAlertMode`), so it survives a reinstall.
 */
import { create } from 'zustand'
import { persist } from 'zustand/middleware'
import type { RestAlertMode } from './nativeSync'

const ALERT_MODES: readonly string[] = ['standard', 'alarm', 'vibrate'] satisfies RestAlertMode[]
/** A value read from a file (backup) is one of the modes this build knows. */
export const isRestAlertMode = (v: unknown): v is RestAlertMode => typeof v === 'string' && ALERT_MODES.includes(v)

export interface TimerPrefs {
  /** How the end-of-rest system alert behaves on Android (silent mode handling). */
  alertMode: RestAlertMode
  /** The notification permission was requested once in context (first rest). */
  permissionAsked: boolean
  /** The "alert came late → battery settings" tip was offered once. */
  batteryTipOffered: boolean
  setAlertMode: (m: RestAlertMode) => void
  markPermissionAsked: () => void
  markBatteryTipOffered: () => void
}

export const useTimerPrefs = create<TimerPrefs>()(
  persist(
    (set) => ({
      alertMode: 'standard',
      permissionAsked: false,
      batteryTipOffered: false,
      setAlertMode: (alertMode) => set({ alertMode }),
      markPermissionAsked: () => set({ permissionAsked: true }),
      markBatteryTipOffered: () => set({ batteryTipOffered: true }),
    }),
    {
      name: 'forma.timer.prefs',
      partialize: (s) => ({ alertMode: s.alertMode, permissionAsked: s.permissionAsked, batteryTipOffered: s.batteryTipOffered }),
    },
  ),
)
