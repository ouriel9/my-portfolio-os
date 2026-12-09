/**
 * /settings — preferences in grouped rows (no cards). Every picker is a Sheet;
 * changes apply at once (language flips the document direction immediately, and
 * template programs the user never edited follow the new language).
 * The rest-timer group is the timer module's own TimerSettingsSection; the workout-screen row
 * and the watch group (v2) live in components/WatchSection.
 */
import { useState } from 'react'
import { resolveTheme, setSettings, useSettings } from '@/app/settings'
import { useActiveProgram } from '@/app/hooks'
import { routes } from '@/app/routes'
import { WEEK_START, type DistanceUnit, type Locale, type SpeedUnit, type ThemePref, type Units, type WeekStartPref } from '@/core/types'
import { BarAndPlatesGroup } from '@/features/tools/components/PlateSettings'
import { defaultSetupKg } from '@/features/tools/plates'
import { plateSettingsStrings } from '@/features/tools/strings'
import { StretchingSettings } from '@/features/stretching/StretchingSettings'
import { TimerSettingsSection } from '@/features/timer/TimerSettingsSection'
import { useStrings } from '@/i18n'
import {
  CalculatorIcon,
  CalendarBlankIcon,
  ChartBarIcon,
  GaugeIcon,
  MoonIcon,
  RulerIcon,
  SneakerMoveIcon,
  NoteIcon,
  ScalesIcon,
  SunIcon,
  TranslateIcon,
} from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { AboutSection } from './components/AboutSection'
import { AnatomySettings } from './components/AnatomySettings'
import { ChoiceSheet } from './components/ChoiceSheet'
import { DataSection } from './components/DataSection'
import { ProfileSection } from './components/ProfileSection'
import { WatchSection, WorkoutScreenRow } from './components/WatchSection'
import { GarminImportSection } from '@/features/imports/components/GarminImportSection'
import { relocalizePrograms } from './relocalize'
import { LANGUAGE_NAMES, settingsStrings } from './strings'

type Picker = 'language' | 'units' | 'theme' | 'week' | 'distance' | 'speed' | null

/** The week-start picker's value: a day the lifter chose, else by language (WeekStartPref). */
const weekPref = (v: WeekStartPref | undefined): WeekStartPref =>
  v === WEEK_START.monday || v === WEEK_START.sunday ? v : WEEK_START.byLanguage

/** Switch the UI language and carry untouched template program text (names, focus lines) along. */
async function changeLanguage(from: Locale, to: Locale) {
  await setSettings({ locale: to })
  await relocalizePrograms(from, to)
}

export default function SettingsPage() {
  const t = useStrings(settingsStrings)
  const ps = useStrings(plateSettingsStrings)
  const s = useSettings()
  const program = useActiveProgram()
  const [picker, setPicker] = useState<Picker>(null)
  const close = (open: boolean) => !open && setPicker(null)
  const dark = resolveTheme(s.theme) === 'dark'
  const week = weekPref(s.weekStartsOn)
  const weekNames: Record<WeekStartPref, string> = { 0: t.weekAuto, 1: t.weekDays.mon, 7: t.weekDays.sun }

  return (
    <>
      <PageHeader title={t.title} back="/" />
      <div className="flex flex-col gap-6">
        <ListGroup title={t.general}>
          <ListRow icon={<TranslateIcon />} label={t.language} detail={LANGUAGE_NAMES[s.locale]} chevron onClick={() => setPicker('language')} />
          <ListRow icon={<ScalesIcon />} label={t.units} detail={t.unitShort[s.units]} chevron onClick={() => setPicker('units')} />
          {/* v3 (§10.1 row 15): distance and treadmill speed units. */}
          <ListRow icon={<RulerIcon />} label={t.distance} detail={t.distanceShort[s.distanceUnit]} chevron onClick={() => setPicker('distance')} />
          <ListRow icon={<SneakerMoveIcon />} label={t.treadmillSpeed} detail={t.speedNames[s.treadmillSpeedUnit]} chevron onClick={() => setPicker('speed')} />
          <ListRow
            icon={dark ? <MoonIcon /> : <SunIcon />}
            label={t.theme}
            detail={t.themeNames[s.theme]}
            chevron
            onClick={() => setPicker('theme')}
          />
          <ListRow
            icon={<CalendarBlankIcon />}
            label={t.weekStart}
            detail={weekNames[week]}
            chevron
            onClick={() => setPicker('week')}
          />
        </ListGroup>

        <ListGroup title={t.logging}>
          <WorkoutScreenRow />
          <ListRow
            icon={<ChartBarIcon />}
            label={t.rpe}
            description={t.rpeHelp}
            switch={{ checked: s.showRpe, onCheckedChange: (v) => void setSettings({ showRpe: v }) }}
          />
          {/* v3 (§10.1 row 10): the 0–10 session effort after "Finish workout". */}
          <ListRow
            icon={<GaugeIcon />}
            label={t.sessionEffort}
            description={t.sessionEffortHelp}
            switch={{ checked: s.askSessionEffort, onCheckedChange: (v) => void setSettings({ askSessionEffort: v }) }}
          />
        </ListGroup>

        <TimerSettingsSection />

        <WatchSection />

        {/* v3 (§10.2 row 22, phase 2a): Health Connect status and the FIT / ZIP file route. */}
        <GarminImportSection />

        <BarAndPlatesGroup title={ps.title} />

        <ListGroup title={t.training}>
          <ListRow icon={<NoteIcon />} label={t.programs} detail={program?.name ?? (program === null ? t.noProgram : undefined)} href={routes.programs} />
          <ListRow icon={<CalculatorIcon />} label={t.tools} description={t.toolsHelp} href={routes.tools()} />
          <AnatomySettings />
        </ListGroup>

        <StretchingSettings />

        <ProfileSection />

        <DataSection />

        <AboutSection />
      </div>

      <ChoiceSheet<Locale>
        open={picker === 'language'}
        onOpenChange={close}
        title={t.language}
        value={s.locale}
        options={[
          { value: 'he', label: <span lang="he">{LANGUAGE_NAMES.he}</span> },
          { value: 'en', label: <span lang="en">{LANGUAGE_NAMES.en}</span> },
        ]}
        onChoose={(locale) => void changeLanguage(s.locale, locale)}
      />
      <ChoiceSheet<Units>
        open={picker === 'units'}
        onOpenChange={close}
        title={t.units}
        description={t.unitsHelp}
        value={s.units}
        options={[
          { value: 'kg', label: t.unitNames.kg },
          { value: 'lb', label: t.unitNames.lb },
        ]}
        onChoose={(units) => void setSettings({ units, ...defaultSetupKg(units) })}
      />
      <ChoiceSheet<ThemePref>
        open={picker === 'theme'}
        onOpenChange={close}
        title={t.theme}
        value={s.theme}
        options={(['system', 'dark', 'light'] as const).map((v) => ({ value: v, label: t.themeNames[v] }))}
        onChoose={(theme) => void setSettings({ theme })}
      />
      <ChoiceSheet<`${WeekStartPref}`>
        open={picker === 'week'}
        onOpenChange={close}
        title={t.weekStart}
        value={`${week}`}
        options={[
          { value: `${WEEK_START.byLanguage}`, label: t.weekAuto, description: t.weekAutoHelp },
          { value: `${WEEK_START.sunday}`, label: t.weekDays.sun },
          { value: `${WEEK_START.monday}`, label: t.weekDays.mon },
        ]}
        onChoose={(v) => void setSettings({ weekStartsOn: weekPref(Number(v) as WeekStartPref) })}
      />
      <ChoiceSheet<DistanceUnit>
        open={picker === 'distance'}
        onOpenChange={close}
        title={t.distance}
        value={s.distanceUnit}
        options={(['km', 'mi'] as const).map((v) => ({ value: v, label: t.distanceNames[v] }))}
        onChoose={(distanceUnit) => void setSettings({ distanceUnit })}
      />
      <ChoiceSheet<SpeedUnit>
        open={picker === 'speed'}
        onOpenChange={close}
        title={t.treadmillSpeed}
        description={t.speedHelp}
        value={s.treadmillSpeedUnit}
        options={(['kmh', 'mph'] as const).map((v) => ({ value: v, label: t.speedNames[v] }))}
        onChoose={(treadmillSpeedUnit) => void setSettings({ treadmillSpeedUnit })}
      />
    </>
  )
}
