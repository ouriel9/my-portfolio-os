/**
 * /settings and /settings/:group (3.2.0, DECISIONS D59). The home lists the groups, one row each
 * (icon, name, what it holds; General shows its values), in four clusters: about me, the workout,
 * the watch, the app. Each group is a page of its own with grouped rows and no row icons; a group
 * with parts titles them (ListGroup titles) and explains in footers and row descriptions.
 *
 *   general    language, appearance, week start · units (weight, distance, treadmill speed)
 *   profile    sex, birth year, heart rate
 *   workout    workout screen, screen on, RPE, session effort · muscle maps
 *   timer      default rest, auto start · the count (§9) · when the rest ends · notifications
 *   plates     the bar and the plates
 *   stretching dominant hand, backhand, modified sleeper, 3-2-1 ticks
 *   watch      Garmin · on the watch (language, fields §15) · music buttons · import from Garmin
 *   data       backup, restore, export, storage · delete everything
 *   about      version, licences
 *
 * Every picker is a Sheet; changes apply at once (language flips the document direction
 * immediately, and template programs the user never edited follow the new language). The tab bar
 * keeps Today lit on every settings page: Settings opens from Today's gear.
 */
import { useState, type ReactNode } from 'react'
import { Redirect, useParams } from 'wouter'
import { routes } from '@/app/routes'
import { setSettings, useSettings } from '@/app/settings'
import { WEEK_START, type DistanceUnit, type Locale, type SpeedUnit, type ThemePref, type Units, type WeekStartPref } from '@/core/types'
import { BarAndPlatesGroup } from '@/features/tools/components/PlateSettings'
import { defaultSetupKg } from '@/features/tools/plates'
import { plateSettingsStrings } from '@/features/tools/strings'
import { StretchingSettings } from '@/features/stretching/StretchingSettings'
import { stretchStrings } from '@/features/stretching/strings'
import { TimerSettingsSection } from '@/features/timer/TimerSettingsSection'
import { ScreenAwakeRow } from '@/features/timer/WorkoutCardSettings'
import { timerStrings } from '@/features/timer/strings'
import { LANGUAGE_NAMES, LOCALES, useStrings } from '@/i18n'
import {
  ArchiveIcon,
  BarbellIcon,
  GearIcon,
  InfoIcon,
  PersonSimpleTaiChiIcon,
  StackIcon,
  TimerIcon,
  UserCircleIcon,
  WatchIcon,
} from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { AboutSection } from './components/AboutSection'
import { AnatomySettings } from './components/AnatomySettings'
import { ChoiceSheet } from './components/ChoiceSheet'
import { DataSection } from './components/DataSection'
import { ProfileSection } from './components/ProfileSection'
import { WatchSection, WorkoutScreenRow } from './components/WatchSection'
import { relocalizePrograms } from './relocalize'
import { settingsStrings } from './strings'
import { watchStrings } from './watchStrings'

export const SETTINGS_GROUPS = ['general', 'profile', 'workout', 'timer', 'plates', 'stretching', 'watch', 'data', 'about'] as const
export type SettingsGroup = (typeof SETTINGS_GROUPS)[number]
const isGroup = (g: string | undefined): g is SettingsGroup => SETTINGS_GROUPS.includes(g as SettingsGroup)

/** The home's clusters: about me, the workout, the watch, the app. */
const CLUSTERS: SettingsGroup[][] = [['general', 'profile'], ['workout', 'timer', 'plates', 'stretching'], ['watch'], ['data', 'about']]

const ICONS: Record<SettingsGroup, ReactNode> = {
  general: <GearIcon />,
  profile: <UserCircleIcon />,
  workout: <BarbellIcon />,
  timer: <TimerIcon />,
  plates: <StackIcon />,
  stretching: <PersonSimpleTaiChiIcon />,
  watch: <WatchIcon />,
  data: <ArchiveIcon />,
  about: <InfoIcon />,
}

/** Each group's name and its line on the home. */
function useGroupText(): Record<SettingsGroup, { title: string; summary: string }> {
  const t = useStrings(settingsStrings)
  const ps = useStrings(plateSettingsStrings)
  const ts = useStrings(timerStrings).settings
  const ws = useStrings(watchStrings)
  const ss = useStrings(stretchStrings)
  const s = useSettings()
  return {
    general: { title: t.general, summary: [LANGUAGE_NAMES[s.locale], t.unitShort[s.units], t.themeNames[s.theme]].join(' · ') },
    profile: { title: t.profile, summary: t.profileSummary },
    workout: { title: t.workout, summary: t.workoutSummary },
    timer: { title: ts.title, summary: t.timerSummary },
    plates: { title: ps.title, summary: t.platesSummary },
    stretching: { title: ss.settingsGroup, summary: t.stretchSummary },
    watch: { title: ws.watch, summary: t.watchSummary },
    data: { title: t.data, summary: t.dataSummary },
    about: { title: t.about, summary: t.aboutSummary },
  }
}

export default function SettingsPage() {
  const { group } = useParams<{ group?: string }>()
  if (group == null) return <SettingsHome />
  if (!isGroup(group)) return <Redirect to={routes.settings} replace />
  return <GroupPage id={group} />
}

function SettingsHome() {
  const t = useStrings(settingsStrings)
  const text = useGroupText()
  return (
    <>
      <PageHeader title={t.title} back="/" />
      <div className="mt-2 flex flex-col gap-6">
        {CLUSTERS.map((ids) => (
          <ListGroup key={ids[0]}>
            {ids.map((id) => (
              <ListRow key={id} icon={ICONS[id]} label={text[id].title} description={text[id].summary} href={routes.settingsGroup(id)} />
            ))}
          </ListGroup>
        ))}
      </div>
    </>
  )
}

function GroupPage({ id }: { id: SettingsGroup }) {
  const text = useGroupText()
  return (
    <>
      <PageHeader title={text[id].title} back={routes.settings} />
      <div className="mt-2 flex flex-col gap-6" data-settings-group={id}>
        <GroupContent id={id} />
      </div>
    </>
  )
}

function GroupContent({ id }: { id: SettingsGroup }) {
  switch (id) {
    case 'general':
      return <GeneralSettings />
    case 'profile':
      return <ProfileSection />
    case 'workout':
      return <WorkoutSettings />
    case 'timer':
      return <TimerSettingsSection />
    case 'plates':
      return <BarAndPlatesGroup />
    case 'stretching':
      return <StretchingSettings />
    case 'watch':
      return <WatchSection />
    case 'data':
      return <DataSection />
    case 'about':
      return <AboutSection />
  }
}

/* ───────────────────────── Workout ───────────────────────── */

function WorkoutSettings() {
  const t = useStrings(settingsStrings)
  const s = useSettings()
  return (
    <>
      <ListGroup>
        <WorkoutScreenRow />
        {/* v3 (§4.21): smart / always / off; it belongs to the workout, not to the rest timer. */}
        <ScreenAwakeRow />
        <ListRow label={t.rpe} description={t.rpeHelp} switch={{ checked: s.showRpe, onCheckedChange: (v) => void setSettings({ showRpe: v }) }} />
        {/* v3 (§10.1 row 10): the 0–10 session effort after "Finish workout". */}
        <ListRow
          label={t.sessionEffort}
          description={t.sessionEffortHelp}
          switch={{ checked: s.askSessionEffort, onCheckedChange: (v) => void setSettings({ askSessionEffort: v }) }}
        />
      </ListGroup>
      <ListGroup title={t.muscleMaps}>
        <AnatomySettings />
      </ListGroup>
    </>
  )
}

/* ───────────────────────── General ───────────────────────── */

type Picker = 'language' | 'units' | 'theme' | 'week' | 'distance' | 'speed' | null

/** The week-start picker's value: a day the lifter chose, else by language (WeekStartPref). */
const weekPref = (v: WeekStartPref | undefined): WeekStartPref =>
  v === WEEK_START.monday || v === WEEK_START.sunday ? v : WEEK_START.byLanguage

/** Switch the UI language and carry untouched template program text (names, focus lines) along. */
async function changeLanguage(from: Locale, to: Locale) {
  await setSettings({ locale: to })
  await relocalizePrograms(from, to)
}

function GeneralSettings() {
  const t = useStrings(settingsStrings)
  const s = useSettings()
  const [picker, setPicker] = useState<Picker>(null)
  const close = (open: boolean) => !open && setPicker(null)
  const week = weekPref(s.weekStartsOn)
  const weekNames: Record<WeekStartPref, string> = { 0: t.weekAuto, 1: t.weekDays.mon, 7: t.weekDays.sun }

  return (
    <>
      <ListGroup>
        <ListRow label={t.language} detail={LANGUAGE_NAMES[s.locale]} chevron onClick={() => setPicker('language')} />
        <ListRow label={t.theme} detail={t.themeNames[s.theme]} chevron onClick={() => setPicker('theme')} />
        <ListRow label={t.weekStart} detail={weekNames[week]} chevron onClick={() => setPicker('week')} />
      </ListGroup>
      {/* v3 (§10.1 row 15): distance and treadmill speed units beside the weight unit. */}
      <ListGroup title={t.unitsGroup}>
        <ListRow label={t.weight} detail={t.unitShort[s.units]} chevron onClick={() => setPicker('units')} />
        <ListRow label={t.distance} detail={t.distanceShort[s.distanceUnit]} chevron onClick={() => setPicker('distance')} />
        <ListRow label={t.treadmillSpeed} detail={t.speedNames[s.treadmillSpeedUnit]} chevron onClick={() => setPicker('speed')} />
      </ListGroup>

      <ChoiceSheet<Locale>
        open={picker === 'language'}
        onOpenChange={close}
        title={t.language}
        value={s.locale}
        // Each language in itself, in its own direction (D74).
        options={LOCALES.map((l) => ({ value: l, label: <span lang={l} dir={l === 'he' ? 'rtl' : 'ltr'}>{LANGUAGE_NAMES[l]}</span> }))}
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
