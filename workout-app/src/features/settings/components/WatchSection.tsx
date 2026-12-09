/**
 * v2 settings: which screen a workout opens (focus mode / full log), and the watch group:
 * the Garmin companion (toggle + live status, open Garmin Connect), music-button
 * control (opt-in, explained honestly) and the watch language. The native rows only do something
 * in the Android app; elsewhere they say so and their switches are off-limits.
 */
import { useEffect, useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import type { Locale, StartMode } from '@/core/types'
import { useStrings } from '@/i18n'
import { getWorkoutSession, type GarminStatus } from '@/native/workoutSession'
import { ArrowSquareOutIcon, PlayIcon, TranslateIcon, VibrateIcon, WatchIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { LANGUAGE_NAMES } from '../strings'
import { watchStrings } from '../watchStrings'
import { ChoiceSheet } from './ChoiceSheet'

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
        icon={<PlayIcon />}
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
  const s = useSettings()
  const bridge = getWorkoutSession()
  const native = bridge.available
  const status = useGarminStatus(s.garminEnabled)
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

  return (
    <>
      <ListGroup title={t.watch}>
        <ListRow
          icon={<WatchIcon />}
          label={t.garmin}
          description={native ? statusText(status) : t.androidOnly}
          disabled={!native}
          switch={{ checked: native && s.garminEnabled, onCheckedChange: toggleGarmin }}
        />
        {canOpenApp && (
          <ListRow
            icon={<ArrowSquareOutIcon />}
            label={t.openWatchApp}
            description={status?.state === 'app-missing' ? t.openWatchAppHelp : undefined}
            onClick={() => void bridge.openGarminApp?.().catch(() => undefined)}
          />
        )}
        <ListRow
          icon={<VibrateIcon />}
          label={t.media}
          description={native ? t.mediaHelp : `${t.androidOnly} ${t.mediaHelp}`}
          disabled={!native}
          switch={{ checked: native && s.watchMediaControl, onCheckedChange: toggleMedia }}
        />
        <ListRow
          icon={<TranslateIcon />}
          label={t.watchLanguage}
          description={t.watchLanguageHelp}
          detail={LANGUAGE_NAMES[s.watchLanguage ?? 'en']}
          chevron
          onClick={() => setLangOpen(true)}
        />
      </ListGroup>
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
