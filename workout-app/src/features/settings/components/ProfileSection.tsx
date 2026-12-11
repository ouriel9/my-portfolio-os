/**
 * v3 Settings › Profile (V3-SPEC §10.1 row 15, §17 decision 7): sex, birth year, resting and
 * maximum heart rate. Every field is optional and starts empty; nothing is ever filled in for the
 * lifter. Values pass `cleanProfile` before they are stored. The footer says what they are for and
 * that they never leave the phone (backups aside).
 */
import { useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import type { Profile } from '@/core/types'
import { useStrings } from '@/i18n'
import { NumberSheet } from '@/features/progress/components/NumberSheet'
import { Button } from '@/ui/Button'
import { CalendarBlankIcon, HeartbeatIcon, UserCircleIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { ChoiceSheet } from './ChoiceSheet'
import { cleanProfile, PROFILE_BOUNDS } from '../profile'
import { settingsStrings } from '../strings'

type Field = 'sex' | 'birthYear' | 'restingHr' | 'maxHr' | null
/** The number fields of the profile (each opens a number sheet). */
export type ProfileNumberField = Exclude<Field, 'sex' | null>

/**
 * One profile number's sheet (birth year, resting or maximum heart rate): validates, saves through
 * `cleanProfile`, and offers Clear when a value is set. 3.1.0: the tennis setup check opens it too.
 */
export function ProfileNumberSheet({ field, open, onOpenChange }: { field: ProfileNumberField; open: boolean; onOpenChange: (open: boolean) => void }) {
  const t = useStrings(settingsStrings)
  const { profile } = useSettings()
  const p: Profile = profile ?? {}
  const save = (v: number) => void setSettings({ profile: cleanProfile({ ...p, [field]: v }) })
  const clear = () => {
    const next = { ...p }
    delete next[field]
    void setSettings({ profile: cleanProfile(next) })
    onOpenChange(false)
  }
  const year = new Date().getFullYear()
  const yearRange: [number, number] = [year - PROFILE_BOUNDS.ageYears[1], year - PROFILE_BOUNDS.ageYears[0]]
  const common = {
    open,
    onOpenChange,
    allowDecimal: false,
    maxIntegerDigits: field === 'birthYear' ? 4 : 3,
    initial: p[field] != null ? String(p[field]) : '',
    onSave: save,
    children:
      p[field] != null ? (
        <Button variant="ghost" block className="mt-2" onClick={clear}>
          {t.clearValue}
        </Button>
      ) : null,
  }
  if (field === 'birthYear') {
    return (
      <NumberSheet
        {...common}
        title={t.birthYear}
        label={t.birthYear}
        grouping={false}
        validate={(v) => (Number.isInteger(v) && v >= yearRange[0] && v <= yearRange[1] ? null : t.invalidRange(yearRange[0], yearRange[1]))}
      />
    )
  }
  const bounds = PROFILE_BOUNDS[field]
  const label = field === 'restingHr' ? t.restingHr : t.maxHr
  return (
    <NumberSheet
      {...common}
      title={label}
      label={label}
      unit={t.bpm}
      validate={(v) => (v >= bounds[0] && v <= bounds[1] ? null : t.invalidRange(bounds[0], bounds[1]))}
    />
  )
}

export function ProfileSection() {
  const t = useStrings(settingsStrings)
  const { profile } = useSettings()
  const [open, setOpen] = useState<Field>(null)
  const p: Profile = profile ?? {}
  const value = (v: number | undefined, unit?: string) => (v != null ? <Num value={v} unit={unit} /> : t.notSetProfile)
  const sheet = (field: ProfileNumberField) => <ProfileNumberSheet field={field} open={open === field} onOpenChange={(o) => setOpen(o ? field : null)} />

  return (
    <>
      <ListGroup title={t.profile} footer={t.profileFooter}>
        <ListRow icon={<UserCircleIcon />} label={t.sex} detail={t.sexNames[p.sex ?? 'unset']} chevron onClick={() => setOpen('sex')} />
        <ListRow icon={<CalendarBlankIcon />} label={t.birthYear} detail={p.birthYear != null ? <Num value={p.birthYear} grouping={false} /> : t.notSetProfile} chevron onClick={() => setOpen('birthYear')} />
        <ListRow icon={<HeartbeatIcon />} label={t.restingHr} detail={value(p.restingHr, t.bpm)} chevron onClick={() => setOpen('restingHr')} />
        <ListRow icon={<HeartbeatIcon weight="fill" />} label={t.maxHr} detail={value(p.maxHr, t.bpm)} chevron onClick={() => setOpen('maxHr')} />
      </ListGroup>

      <ChoiceSheet<'male' | 'female' | 'unset'>
        open={open === 'sex'}
        onOpenChange={(o) => setOpen(o ? 'sex' : null)}
        title={t.sex}
        value={p.sex ?? 'unset'}
        options={(['female', 'male', 'unset'] as const).map((v) => ({ value: v, label: t.sexNames[v] }))}
        onChoose={(v) => {
          const next = { ...p }
          if (v === 'unset') delete next.sex
          else next.sex = v
          void setSettings({ profile: cleanProfile(next) })
        }}
      />
      {sheet('birthYear')}
      {sheet('restingHr')}
      {sheet('maxHr')}
    </>
  )
}
