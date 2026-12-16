/**
 * CONTRACT (owned by the timer module): settings section embedded in the
 * Settings page — default rest, auto-start, the rest count's direction and total (3.2.0),
 * sound/vibration, alert mode
 * (standard / ring on silent / vibrate, Android), keep screen on, and the
 * notification permission status with an in-context request button, plus the
 * Android battery tip (deep link to the system list).
 *
 *   <TimerSettingsSection />   // renders two ListGroups; full-bleed, brings its own gutters
 */
import { useState, type ReactNode } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import { Button, Duration, ListGroup, ListRow, Sheet } from '@/ui'
import {
  ArrowsDownUpIcon,
  BellIcon,
  HourglassMediumIcon,
  InfoIcon,
  RepeatIcon,
  SpeakerHighIcon,
  TimerIcon,
  VibrateIcon,
  WarningCircleIcon,
} from '@/ui/icons'
import type { RestAlertMode } from './nativeSync'
import { REST_STEP_SEC, RestPicker } from './RestPicker'
import { timerStrings } from './strings'
import { useTimerPrefs } from './timerPrefs'
import { useTimerPermissions } from './useTimerPermissions'
import { ScreenAwakeRow, WorkoutCardRows } from './WorkoutCardSettings'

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
    <div className="flex flex-col gap-6">
      <ListGroup title={t.title}>
        <ListRow
          icon={<TimerIcon />}
          label={t.defaultRest}
          detail={<Duration seconds={s.defaultRestSec} />}
          onClick={() => setRestOpen(true)}
          chevron
        />
        <ListRow
          icon={<RepeatIcon />}
          label={t.autoStart}
          description={t.autoStartHint}
          switch={{ checked: s.autoStartRest, onCheckedChange: (v) => void setSettings({ autoStartRest: v }) }}
        />
        {/* 3.2.0 (§9, D57): how the rest count reads; the watch gets both with the workout state (`rd`). */}
        <ListRow
          icon={<ArrowsDownUpIcon />}
          label={t.restCountUp}
          description={t.restCountUpHint}
          switch={{ checked: s.restCountUp, onCheckedChange: (restCountUp) => void setSettings({ restCountUp }) }}
        />
        <ListRow
          icon={<HourglassMediumIcon />}
          label={t.restShowTotal}
          description={t.restShowTotalHint}
          switch={{ checked: s.restShowTotal, onCheckedChange: (restShowTotal) => void setSettings({ restShowTotal }) }}
        />
        <ListRow
          icon={<SpeakerHighIcon />}
          label={t.sound}
          switch={{ checked: s.restSound, onCheckedChange: (v) => void setSettings({ restSound: v }) }}
        />
        <ListRow
          icon={<VibrateIcon />}
          label={t.vibration}
          switch={{ checked: s.restVibration, onCheckedChange: (v) => void setSettings({ restVibration: v }) }}
        />
        {android && (
          <ListRow
            icon={<BellIcon />}
            label={t.alertMode}
            detail={t.alertModes[alertMode]}
            onClick={() => setModeOpen(true)}
            chevron
          />
        )}
        {/* v3 (§4.21): smart / always / off replaces the v2 switch. */}
        <ScreenAwakeRow />
        <WorkoutCardRows perms={perms} />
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
    </div>
  )
}

/* ───────────────────────── notifications ───────────────────────── */

function NotificationsGroup({ perms }: { perms: ReturnType<typeof useTimerPermissions> }) {
  const t = useStrings(timerStrings).settings
  const { platform, notifications: st, android } = perms
  const why = platform === 'android' ? t.notifWhyAndroid : platform === 'web' ? t.notifWhyWeb : undefined

  let help: ReactNode = null
  if (st === 'prompt') {
    help = (
      <Hint
        icon={<InfoIcon />}
        text={why}
        action={
          <Button variant="secondary" onClick={() => void perms.request()}>
            {t.allowNotifications}
          </Button>
        }
      />
    )
  } else if (st === 'denied') {
    help =
      platform === 'android' ? (
        <Hint
          icon={<WarningCircleIcon />}
          text={t.notifDenied}
          action={
            <Button variant="secondary" onClick={() => void perms.openNotificationSettings()}>
              {t.openNotificationSettings}
            </Button>
          }
        />
      ) : (
        <Hint icon={<WarningCircleIcon />} text={platform === 'web' ? t.notifDeniedWeb : t.notifDenied} />
      )
  }

  return (
    <div className="flex flex-col gap-3">
      <ListGroup title={t.notifications} footer={platform === 'web' ? t.webHonest : undefined}>
        <ListRow icon={<BellIcon />} label={t.notifPermission} detail={t.notifStatus[st]} />
      </ListGroup>
      {help}

      {platform === 'android' && android && (
        <>
          {st === 'granted' && android.exactAlarm === 'denied' && (
            <Hint
              icon={<InfoIcon />}
              text={t.exactAlarmOff}
              action={
                <Button variant="secondary" onClick={() => void perms.openExactAlarmSettings()}>
                  {t.allowExactAlarm}
                </Button>
              }
            />
          )}
          {st === 'granted' && android.promoted === 'denied' && (
            <Hint
              icon={<InfoIcon />}
              text={t.liveUpdatesOff}
              action={
                <Button variant="secondary" onClick={() => void perms.openNotificationSettings(true)}>
                  {t.openLiveUpdates}
                </Button>
              }
            />
          )}
          {android.batteryUnrestricted ? (
            <Hint icon={<InfoIcon />} text={t.batteryOk} />
          ) : (
            <Hint
              icon={<InfoIcon />}
              title={t.batteryTitle}
              text={t.batteryBody}
              action={
                <Button variant="secondary" onClick={() => void perms.openBatterySettings()}>
                  {t.openBatterySettings}
                </Button>
              }
            />
          )}
        </>
      )}
    </div>
  )
}

/** A short explanatory block under a group: optional icon + title + text, then one action. */
function Hint({ icon, title, text, action }: { icon?: ReactNode; title?: string; text?: string; action?: ReactNode }) {
  return (
    <div className="flex gap-3 px-4">
      {icon && <span className="mt-0.5 grid size-6 shrink-0 place-items-center text-ink-3 [&_svg]:size-5">{icon}</span>}
      <div className="flex min-w-0 flex-1 flex-col items-start gap-2">
        {(title || text) && (
          <p className="text-caption text-ink-2">
            {title && <span className="block text-label text-ink">{title}</span>}
            {text}
          </p>
        )}
        {action}
      </div>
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
