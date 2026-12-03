/**
 * Timer-only preferences that are not (yet) part of `Settings` in src/core/types.ts.
 * Persisted to localStorage. If the lead moves `restAlertMode` into Settings later, read it
 * from there and keep this store as the fallback.
 */
import { create } from 'zustand'
import { persist } from 'zustand/middleware'
import type { RestAlertMode } from './nativeSync'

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
