/**
 * CONTRACT (owned by the timer module): the rest-timer page of Settings (3.2.0, D59), four groups:
 *  - the default rest and auto-start;
 *  - the count (§9, D57): up or down and with the total, a live preview on the group's title line;
 *  - when the rest ends: sound, vibration, the alert mode (Android: standard / ring on silent /
 *    vibrate) and the earbud chime;
 *  - notifications: the permission, the card style and Live Updates (Android), then a line and a
 *    button for each thing missing (permission, exact alarms, Live Updates, battery).
 * The screen-on row lives on the workout page (`ScreenAwakeRow`).
 *
 *   <TimerSettingsSection />   // full-bleed ListGroups that bring their own gutters
 */
import { useState, type ReactNode } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import { Button, Duration, ListGroup, ListRow, Sheet } from '@/ui'
import type { RestAlertMode } from './nativeSync'
import { REST_STEP_SEC, RestPicker } from './RestPicker'
import { timerStrings } from './strings'
import { useTimerPrefs } from './timerPrefs'
import { useTimerPermissions } from './useTimerPermissions'
import { restClock } from './restDisplay'
import { EarbudChimeRow, WorkoutCardRows } from './WorkoutCardSettings'

const MIN_REST = 30
const MAX_REST = 300
const ALERT_MODES: RestAlertMode[] = ['standard', 'alarm', 'vibrate']

export function TimerSettingsSection() {
  const t = useStrings(timerStrings).settings
  const s = useSettings()
  const alertMode = useTimerPrefs((p) => p.alertMode)
  const setAlertMode = useTimerPrefs((p) => p.setAlertMode)
  const perms = useTimerPermissions()
  const android = perms.platform === 'android'
  const [restOpen, setRestOpen] = useState(false)
  const [modeOpen, setModeOpen] = useState(false)

  return (
    <>
      <ListGroup>
        <ListRow label={t.defaultRest} detail={<Duration seconds={s.defaultRestSec} />} onClick={() => setRestOpen(true)} chevron />
        <ListRow
          label={t.autoStart}
          description={t.autoStartHint}
          switch={{ checked: s.autoStartRest, onCheckedChange: (v) => void setSettings({ autoStartRest: v }) }}
        />
      </ListGroup>

      {/* 3.2.0 (§9, D57): how the rest count reads; the watch gets both with the workout state (`rd`). */}
      <ListGroup title={t.countGroup} action={<CountPreview />} footer={t.countFooter}>
        <ListRow
          label={t.restCountUp}
          description={t.restCountUpHint}
          switch={{ checked: s.restCountUp, onCheckedChange: (restCountUp) => void setSettings({ restCountUp }) }}
        />
        <ListRow
          label={t.restShowTotal}
          description={t.restShowTotalHint}
          switch={{ checked: s.restShowTotal, onCheckedChange: (restShowTotal) => void setSettings({ restShowTotal }) }}
        />
      </ListGroup>

      <ListGroup title={t.endGroup} footer={android ? t.alertModeFooter : undefined}>
        <ListRow label={t.sound} switch={{ checked: s.restSound, onCheckedChange: (v) => void setSettings({ restSound: v }) }} />
        <ListRow label={t.vibration} switch={{ checked: s.restVibration, onCheckedChange: (v) => void setSettings({ restVibration: v }) }} />
        {android && <ListRow label={t.alertMode} detail={t.alertModes[alertMode]} onClick={() => setModeOpen(true)} chevron />}
        <EarbudChimeRow perms={perms} />
      </ListGroup>

      <NotificationsGroup perms={perms} />

      <RestPickerSheet open={restOpen} onOpenChange={setRestOpen} value={s.defaultRestSec} />

      <Sheet open={modeOpen} onOpenChange={setModeOpen} title={t.alertMode}>
        <ListGroup footer={t.alertModeFooter}>
          {ALERT_MODES.map((m) => (
            <ListRow
              key={m}
              label={t.alertModes[m]}
              description={t.alertModeHints[m]}
              selected={alertMode === m}
              onClick={() => {
                setAlertMode(m)
                setModeOpen(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>
    </>
  )
}

/**
 * The count as the switches make it read, on the group's title line: 38 s into a 2:00 rest
 * ("1:22", "0:38", "1:22 / 2:00", "0:38 / 2:00"), the total smaller, as on the workout screens.
 */
function CountPreview() {
  const t = useStrings(timerStrings).settings
  const s = useSettings()
  const { count, total } = restClock(82, 120, s)
  return (
    <span className="flex items-baseline gap-1.5" data-testid="rest-count-preview">
      <span className="text-caption text-ink-3">{t.countExample}</span>
      <bdi dir="ltr" className="num text-label text-ink">
        {count}
        {total && <span className="text-caption text-ink-2"> / {total}</span>}
      </bdi>
    </span>
  )
}

/* ───────────────────────── notifications ───────────────────────── */

function NotificationsGroup({ perms }: { perms: ReturnType<typeof useTimerPermissions> }) {
  const t = useStrings(timerStrings).settings
  const { platform, notifications: st, android } = perms
  const why = platform === 'android' ? t.notifWhyAndroid : platform === 'web' ? t.notifWhyWeb : undefined
  const button = (label: string, onClick: () => void) => (
    <Button variant="secondary" onClick={onClick}>
      {label}
    </Button>
  )

  // What is missing, under the group: each a line and the one button that fixes it.
  const hints: ReactNode[] = []
  if (st === 'prompt') hints.push(<Hint key="prompt" text={why} action={button(t.allowNotifications, () => void perms.request())} />)
  else if (st === 'denied')
    hints.push(
      platform === 'android' ? (
        <Hint key="denied" text={t.notifDenied} action={button(t.openNotificationSettings, () => void perms.openNotificationSettings())} />
      ) : (
        <Hint key="denied" text={platform === 'web' ? t.notifDeniedWeb : t.notifDenied} />
      ),
    )
  if (platform === 'android' && android) {
    if (st === 'granted' && android.exactAlarm === 'denied')
      hints.push(<Hint key="exact" text={t.exactAlarmOff} action={button(t.allowExactAlarm, () => void perms.openExactAlarmSettings())} />)
    if (st === 'granted' && android.promoted === 'denied')
      hints.push(<Hint key="live" text={t.liveUpdatesOff} action={button(t.openLiveUpdates, () => void perms.openNotificationSettings(true))} />)
    hints.push(
      android.batteryUnrestricted ? (
        <Hint key="battery" text={t.batteryOk} />
      ) : (
        <Hint key="battery" title={t.batteryTitle} text={t.batteryBody} action={button(t.openBatterySettings, () => void perms.openBatterySettings())} />
      ),
    )
  }

  return (
    <div className="flex flex-col gap-4">
      <ListGroup title={t.notifications} footer={platform === 'web' ? t.webHonest : undefined}>
        <ListRow label={t.notifPermission} detail={t.notifStatus[st]} />
        <WorkoutCardRows perms={perms} />
      </ListGroup>
      {hints}
    </div>
  )
}

/** A line under a group on what is missing (an optional title), and the one button that fixes it. */
function Hint({ title, text, action }: { title?: string; text?: string; action?: ReactNode }) {
  return (
    <div className="flex flex-col items-start gap-2 px-4">
      {(title || text) && (
        <p className="text-caption text-ink-2">
          {title && <span className="block text-label text-ink">{title}</span>}
          {text}
        </p>
      )}
      {action}
    </div>
  )
}

/* ───────────────────────── default rest picker ───────────────────────── */

function RestPickerSheet({ open, onOpenChange, value }: { open: boolean; onOpenChange: (o: boolean) => void; value: number }) {
  const t = useStrings(timerStrings).settings
  // Local value while the sheet is open (the live query lags behind fast auto-repeat), written through.
  const [draft, setDraft] = useState(value)
  const [wasOpen, setWasOpen] = useState(open)
  if (open !== wasOpen) {
    setWasOpen(open)
    if (open) setDraft(clampRest(value))
  }
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.defaultRest}
      description={t.defaultRestHint}
      footer={
        <Button size="lg" block onClick={() => onOpenChange(false)}>
          {t.done}
        </Button>
      }
    >
      <RestPicker
        className="pt-2"
        label={t.defaultRest}
        value={draft}
        min={MIN_REST}
        max={MAX_REST}
        onValueChange={(v) => {
          setDraft(v)
          void setSettings({ defaultRestSec: v })
        }}
      />
    </Sheet>
  )
}

const clampRest = (v: number) => Math.min(MAX_REST, Math.max(MIN_REST, Math.round(v / REST_STEP_SEC) * REST_STEP_SEC))
