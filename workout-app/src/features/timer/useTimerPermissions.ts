/**
 * Notification permission status for the rest timer, per platform, refreshed when the user
 * comes back from system settings. Requests are made only from a tap (in context).
 */
import { useCallback, useEffect, useState } from 'react'
import { RestTimer, type RestTimerPermissionStatus } from '@/native/restTimer'
import { timerPlatform, timerUiPlatform, type TimerPlatform } from './platform'
import { requestWebNotificationPermission } from './sync'

export type NotifStatus = 'granted' | 'denied' | 'prompt' | 'unsupported'

export interface TimerPermissions {
  platform: TimerPlatform
  notifications: NotifStatus
  /** Android only. */
  android: RestTimerPermissionStatus | null
  request: () => Promise<void>
  openNotificationSettings: (promoted?: boolean) => Promise<void>
  openExactAlarmSettings: () => Promise<void>
  openBatterySettings: () => Promise<void>
}

/** Shown in the browser when the Android UI is forced for screenshots (no plugin there). */
const DEV_ANDROID: RestTimerPermissionStatus = {
  notifications: 'prompt',
  exactAlarm: 'granted',
  promoted: 'unavailable',
  batteryUnrestricted: false,
}

const toStatus = (s: string): NotifStatus =>
  s === 'granted' ? 'granted' : s === 'denied' ? 'denied' : s === 'unsupported' ? 'unsupported' : 'prompt'

async function readStatus(platform: TimerPlatform): Promise<{ notifications: NotifStatus; android: RestTimerPermissionStatus | null }> {
  const real = timerPlatform()
  if (platform === 'android') {
    if (real !== 'android') return { notifications: toStatus(DEV_ANDROID.notifications), android: DEV_ANDROID }
    const st = await RestTimer.checkPermissions()
    return { notifications: toStatus(st.notifications), android: st }
  }
  if (platform === 'ios' && real === 'ios') {
    const { LocalNotifications } = await import('@capacitor/local-notifications')
    const st = await LocalNotifications.checkPermissions()
    return { notifications: toStatus(st.display), android: null }
  }
  if (typeof Notification === 'undefined') return { notifications: 'unsupported', android: null }
  return { notifications: Notification.permission === 'default' ? 'prompt' : toStatus(Notification.permission), android: null }
}

export function useTimerPermissions(): TimerPermissions {
  const platform = timerUiPlatform()
  const [state, setState] = useState<{ notifications: NotifStatus; android: RestTimerPermissionStatus | null }>({
    notifications: 'prompt',
    android: null,
  })

  const refresh = useCallback(() => {
    readStatus(platform)
      .then(setState)
      .catch(() => setState({ notifications: 'unsupported', android: null }))
  }, [platform])

  useEffect(() => {
    refresh()
    const onVisible = () => document.visibilityState === 'visible' && refresh()
    document.addEventListener('visibilitychange', onVisible)
    let remove: (() => void) | null = null
    if (timerPlatform() !== 'web') {
      void import('@capacitor/app').then(({ App }) =>
        App.addListener('resume', refresh).then((h) => {
          remove = () => void h.remove()
        }),
      )
    }
    return () => {
      document.removeEventListener('visibilitychange', onVisible)
      remove?.()
    }
  }, [refresh])

  const native = platform === 'android' && timerPlatform() === 'android'
  const apply = (st: RestTimerPermissionStatus) => setState({ notifications: toStatus(st.notifications), android: st })

  return {
    platform,
    ...state,
    request: async () => {
      try {
        if (native) {
          const cur = await RestTimer.checkPermissions()
          // Two denials and Android stops showing the prompt: go to the settings screen instead.
          apply(cur.notifications === 'denied' ? await RestTimer.openNotificationSettings() : await RestTimer.requestPermissions())
        } else if (platform === 'ios' && timerPlatform() === 'ios') {
          const { LocalNotifications } = await import('@capacitor/local-notifications')
          await LocalNotifications.requestPermissions()
          refresh()
        } else if (platform === 'web') {
          await requestWebNotificationPermission()
          refresh()
        }
      } catch {
        refresh()
      }
    },
    openNotificationSettings: async (promoted) => {
      if (!native) return
      try {
        apply(await RestTimer.openNotificationSettings(promoted ? { promoted: true } : undefined))
      } catch {
        refresh()
      }
    },
    openExactAlarmSettings: async () => {
      if (!native) return
      try {
        apply(await RestTimer.openExactAlarmSettings())
      } catch {
        refresh()
      }
    },
    openBatterySettings: async () => {
      if (!native) return
      try {
        apply(await RestTimer.openBatterySettings())
      } catch {
        refresh()
      }
    },
  }
}
