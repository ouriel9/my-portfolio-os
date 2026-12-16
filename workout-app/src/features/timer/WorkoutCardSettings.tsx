/**
 * The v3 Settings rows of V3-WORKOUT-UX §4.21:
 *  - the workout page: "מסך דולק בזמן אימון": smart / always / off (`screenAwake`; the v2
 *    `keepScreenOn` is written alongside as `screenAwake !== 'off'` for older builds and backups);
 *  - the rest-timer page, Android: "סגנון ההתראה" (auto / colour card / Live Update, the last on
 *    Android 16+ only and marked experimental while auto does not pick it), its "עדכונים חיים"
 *    status row, and "צליל בסוף מנוחה באוזניות";
 *  - the hidden "force the Live Update" switch, shown only while it is on (turned on by 7 taps on
 *    the version in About: `useDebugTaps`).
 */
import { useRef, useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import type { NotificationStyle, ScreenAwake } from '@/core/types'
import { useLiveCard } from '@/features/focus/liveCard'
import { useStrings } from '@/i18n'
import { keepAwakeSupported } from '@/native/keepAwake'
import { getWorkoutSession } from '@/native/workoutSession'
import { ListGroup, ListRow, Sheet } from '@/ui'
import { toast } from '@/ui/Toaster'
import { timerStrings } from './strings'
import type { useTimerPermissions } from './useTimerPermissions'

/** Auto picks the Live Update only once it is verified on the owner's phone (§4.2); until then, the card. */
export const AUTO_LIVE_VERIFIED = false

const AWAKE: ScreenAwake[] = ['smart', 'always', 'off']
const STYLES: NotificationStyle[] = ['auto', 'card', 'live']

/** Below Android 16 a stored "Live Update" (a backup from a newer phone) renders as the colour card natively. */
export const effectiveStyle = (style: NotificationStyle, live16: boolean): NotificationStyle => (style === 'live' && !live16 ? 'card' : style)

export function ScreenAwakeRow() {
  const t = useStrings(timerStrings).settings
  const s = useSettings()
  const [open, setOpen] = useState(false)
  const ok = keepAwakeSupported()
  return (
    <>
      <ListRow
        label={t.screenAwake}
        description={ok ? t.screenAwakeHints[s.screenAwake] : t.keepScreenOnUnsupported}
        detail={ok ? t.screenAwakeModes[s.screenAwake] : undefined}
        disabled={!ok}
        onClick={() => setOpen(true)}
        chevron
      />
      <Sheet open={open} onOpenChange={setOpen} title={t.screenAwake}>
        <ListGroup>
          {AWAKE.map((m) => (
            <ListRow
              key={m}
              label={t.screenAwakeModes[m]}
              description={t.screenAwakeHints[m]}
              selected={s.screenAwake === m}
              onClick={() => {
                void setSettings({ screenAwake: m, keepScreenOn: m !== 'off' })
                setOpen(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>
    </>
  )
}

/** Android only: the card style and the Live Updates status (the rest-timer page's notifications group). */
export function WorkoutCardRows({ perms }: { perms: ReturnType<typeof useTimerPermissions> }) {
  const t = useStrings(timerStrings).settings
  const s = useSettings()
  const liveCard = useLiveCard((x) => x.liveCard)
  const [open, setOpen] = useState(false)
  if (perms.platform !== 'android') return null
  const promoted = perms.android?.promoted ?? 'unavailable'
  // Android 16+: the system can promote the card (the permission exists at all).
  const live16 = promoted !== 'unavailable'
  const styles = STYLES.filter((x) => x !== 'live' || live16)
  const autoLive = AUTO_LIVE_VERIFIED && live16 ? true : liveCard === 'promoted'
  const effective = effectiveStyle(s.notificationStyle, live16)
  const chosen = effective === 'auto' ? t.notifStyleAuto(autoLive ? t.notifStyles.live : t.notifStyles.card) : t.notifStyles[effective]
  const showLive = live16 && (effective === 'live' || (effective === 'auto' && autoLive))
  const liveState = liveCard === 'promoted' ? 'on' : promoted === 'denied' ? 'off' : 'unavailable'
  const experimental = !AUTO_LIVE_VERIFIED
  return (
    <>
      <ListRow label={t.notifStyle} detail={chosen} description={t.notifStyleHints[effective]} onClick={() => setOpen(true)} chevron />
      {showLive && (
        <ListRow
          label={t.liveUpdates}
          detail={t.liveUpdatesStatus[liveState]}
          description={liveState === 'unavailable' ? t.liveUpdatesUnavailable : undefined}
          onClick={liveState === 'off' ? () => void getWorkoutSession().openPromotionSettings() : undefined}
          chevron={liveState === 'off'}
        />
      )}
      {s.debugForceLive && (
        <ListRow
          label={t.debugForceLive}
          description={t.debugForceLiveHint}
          switch={{ checked: s.debugForceLive, onCheckedChange: (v) => void setSettings({ debugForceLive: v }) }}
        />
      )}
      <Sheet open={open} onOpenChange={setOpen} title={t.notifStyle}>
        <ListGroup>
          {styles.map((m) => (
            <ListRow
              key={m}
              label={
                m === 'live' && experimental ? (
                  <span className="inline-flex flex-wrap items-center gap-2">
                    {t.notifStyles[m]}
                    <span className="rounded-full bg-tonal px-2 py-0.5 text-caption font-medium text-ink-2">{t.experimental}</span>
                  </span>
                ) : (
                  t.notifStyles[m]
                )
              }
              description={t.notifStyleHints[m]}
              selected={effective === m}
              onClick={() => {
                void setSettings({ notificationStyle: m })
                setOpen(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>
    </>
  )
}

/** Android only: the rest-end chime in earbuds (the rest-timer page's "when the rest ends" group). */
export function EarbudChimeRow({ perms }: { perms: ReturnType<typeof useTimerPermissions> }) {
  const t = useStrings(timerStrings).settings
  const s = useSettings()
  if (perms.platform !== 'android') return null
  return (
    <ListRow
      label={t.earbudChime}
      description={t.earbudChimeHint}
      switch={{ checked: s.earbudChime, onCheckedChange: (v) => void setSettings({ earbudChime: v }) }}
    />
  )
}

/**
 * Settings › About: 7 taps on the version within 4 s toggle the hidden "force the Live Update"
 * switch (§4.21). Returns the row's click handler.
 */
export function useDebugTaps(): () => void {
  const t = useStrings(timerStrings).settings
  const s = useSettings()
  const taps = useRef<number[]>([])
  return () => {
    const now = Date.now()
    taps.current = [...taps.current.filter((x) => now - x < 4000), now]
    if (taps.current.length < 7) return
    taps.current = []
    const on = !s.debugForceLive
    void setSettings({ debugForceLive: on })
    toast(on ? t.debugOn : t.debugOff)
  }
}
