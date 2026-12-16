/**
 * v2 settings: which screen a workout opens (focus mode / full log, on the workout page), and the
 * watch page (3.2.0, D59): the Garmin companion (toggle + live status, open Garmin Connect, the
 * recording rows), on the watch (its language and fields), controls (music buttons, opt-in,
 * explained honestly), then the Garmin import rows. The native rows only do something in the
 * Android app; elsewhere they say so and their switches are off-limits.
 */
import { useEffect, useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import type { Locale, StartMode } from '@/core/types'
import { useStrings } from '@/i18n'
import { useWatchAppStatus } from '@/features/focus/useFocusLive'
import { GarminImportRows } from '@/features/imports/components/GarminImportSection'
import { TennisHrSetupRow } from '@/features/imports/components/TennisHrSetup'
import { useFileImport } from '@/features/imports/components/shared'
import { useHcStatus } from '@/features/imports/hooks'
import { isOldAndroid } from '@/features/imports/status'
import { importStrings } from '@/features/imports/strings'
import { getWatchMetrics } from '@/native/watchMetrics'
import { getWorkoutSession, type GarminStatus } from '@/native/workoutSession'
import { ListGroup, ListRow } from '@/ui/List'
import { LANGUAGE_NAMES } from '../strings'
import { watchStrings } from '../watchStrings'
import { ChoiceSheet } from './ChoiceSheet'
import { WatchFieldsRow } from './WatchFieldsRow'

/** Latin device names inside Hebrew text: isolated so "(Gen 2)" never flips. */
const iso = (s: string) => `⁨${s}⁩`

const POLL_MS = 4000

/** The companion's status, refreshed while the screen is visible (and after every toggle). */
function useGarminStatus(enabled: boolean): GarminStatus | null {
  const bridge = getWorkoutSession()
  const [status, setStatus] = useState<GarminStatus | null>(null)
  useEffect(() => {
    if (!bridge.available) return
    let alive = true
    const load = () => {
      if (document.visibilityState !== 'visible') return
      bridge
        .getGarminStatus()
        .then((s) => alive && setStatus(s))
        .catch(() => alive && setStatus({ state: 'unavailable' }))
    }
    load()
    const h = setInterval(load, POLL_MS)
    document.addEventListener('visibilitychange', load)
    return () => {
      alive = false
      clearInterval(h)
      document.removeEventListener('visibilitychange', load)
    }
  }, [bridge, enabled])
  return status
}

export function WorkoutScreenRow() {
  const t = useStrings(watchStrings)
  const s = useSettings()
  const [open, setOpen] = useState(false)
  const mode = s.defaultStartMode ?? 'focus'
  return (
    <>
      <ListRow
        label={t.workoutScreen}
        detail={mode === 'classic' ? t.screenClassic : t.screenFocus}
        chevron
        onClick={() => setOpen(true)}
      />
      <ChoiceSheet<StartMode>
        open={open}
        onOpenChange={setOpen}
        title={t.workoutScreen}
        description={t.workoutScreenHelp}
        value={mode}
        options={[
          { value: 'focus', label: t.screenFocus, description: t.screenFocusHelp },
          { value: 'classic', label: t.screenClassic, description: t.screenClassicHelp },
        ]}
        onChoose={(defaultStartMode) => void setSettings({ defaultStartMode })}
      />
    </>
  )
}

export function WatchSection() {
  const t = useStrings(watchStrings)
  const it = useStrings(importStrings)
  const s = useSettings()
  const bridge = getWorkoutSession()
  const native = bridge.available
  const status = useGarminStatus(s.garminEnabled)
  // v3 (§10.2 row 22): the Garmin import rows belong to this group ("Watch and controls").
  const file = useFileImport()
  const { status: hc } = useHcStatus()
  const [langOpen, setLangOpen] = useState(false)

  const statusText = (st: GarminStatus | null): string => {
    if (!s.garminEnabled) return t.garminDisabled
    if (!st) return t.garminChecking
    switch (st.state) {
      case 'unavailable':
        return t.garminUnavailable
      case 'disabled':
        return t.garminDisabled
      case 'searching':
        return t.garminSearching
      case 'app-missing':
        return t.garminAppMissing(iso(st.device))
      case 'connected':
        return t.garminConnected(iso(st.device))
    }
  }

  const toggleGarmin = (on: boolean) => {
    void setSettings({ garminEnabled: on })
    void bridge.setGarminEnabled(on).catch(() => undefined)
    if (on) void bridge.requestPermissions().catch(() => undefined)
  }
  const toggleMedia = (on: boolean) => {
    void setSettings({ watchMediaControl: on })
    void bridge.setMediaControl(on).catch(() => undefined)
    if (on) void bridge.requestPermissions().catch(() => undefined)
  }

  const canOpenApp = native && !!bridge.openGarminApp && s.garminEnabled && (status?.state === 'app-missing' || status?.state === 'connected')
  // v3 (Garmin 2b): the recording rows, only while the companion is on.
  const garminOn = (native || getWatchMetrics().available) && s.garminEnabled
  const [app] = useWatchAppStatus(garminOn)
  const toggleRecord = (on: boolean) => {
    void setSettings({ garminRecord: on })
    void getWatchMetrics().setRecording(on)
  }

  return (
    <>
      <ListGroup>
        <ListRow
          label={t.garmin}
          description={native ? statusText(status) : t.androidOnly}
          disabled={!native}
          switch={{ checked: native && s.garminEnabled, onCheckedChange: toggleGarmin }}
        />
        {canOpenApp && (
          <ListRow
            label={t.openWatchApp}
            description={status?.state === 'app-missing' ? t.openWatchAppHelp : undefined}
            onClick={() => void bridge.openGarminApp?.().catch(() => undefined)}
          />
        )}
        {garminOn && app?.watchApp === 'v2' && s.garminRecord && <ListRow label={t.watchAppOld} description={t.watchAppOldHelp} />}
        {garminOn && (
          <>
            <ListRow label={t.recordGarmin} description={t.recordGarminHelp} switch={{ checked: s.garminRecord, onCheckedChange: toggleRecord }} />
            <ListRow
              label={t.watchHr}
              description={t.watchHrHelp}
              switch={{ checked: s.watchHeartRate, onCheckedChange: (watchHeartRate) => void setSettings({ watchHeartRate }) }}
            />
            <ListRow
              label={t.askOpen}
              description={t.askOpenHelp}
              switch={{ checked: s.openWatchApp, onCheckedChange: (openWatchApp) => void setSettings({ openWatchApp }) }}
            />
          </>
        )}
      </ListGroup>

      <ListGroup title={t.onWatch}>
        <ListRow label={t.watchLanguage} description={t.watchLanguageHelp} detail={LANGUAGE_NAMES[s.watchLanguage ?? 'en']} chevron onClick={() => setLangOpen(true)} />
        {/* 3.2.0 (§10, §15): what the watch shows around the big number. */}
        <WatchFieldsRow />
        {/* 3.2.0 (§7, D71): the watch counts the reps; off until checked on real sets. */}
        <ListRow
          label={t.repCount}
          description={t.repCountHelp}
          switch={{ checked: s.watchRepCount, onCheckedChange: (watchRepCount) => void setSettings({ watchRepCount }) }}
        />
      </ListGroup>

      <ListGroup footer={t.mediaFooter}>
        <ListRow
          label={t.media}
          description={native ? t.mediaHelp : `${t.androidOnly} ${t.mediaHelp}`}
          disabled={!native}
          switch={{ checked: native && s.watchMediaControl, onCheckedChange: toggleMedia }}
        />
      </ListGroup>

      {/* v3 (§10.2 row 22): the Garmin import rows; 3.1.0 (§18.5): what the effort from heart rate needs for tennis. */}
      <ListGroup footer={isOldAndroid(hc) ? it.oldAndroid : undefined}>
        <GarminImportRows input={file} />
        <TennisHrSetupRow />
      </ListGroup>
      {file.input}
      <ChoiceSheet<Locale>
        open={langOpen}
        onOpenChange={setLangOpen}
        title={t.watchLanguage}
        description={t.watchLanguageHelp}
        value={s.watchLanguage ?? 'en'}
        options={[
          { value: 'en', label: <span lang="en">{LANGUAGE_NAMES.en}</span> },
          { value: 'he', label: <span lang="he">{LANGUAGE_NAMES.he}</span> },
        ]}
        onChoose={(watchLanguage) => void setSettings({ watchLanguage })}
      />
    </>
  )
}
