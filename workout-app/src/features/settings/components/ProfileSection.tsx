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

export function ProfileSection() {
  const t = useStrings(settingsStrings)
  const { profile } = useSettings()
  const [open, setOpen] = useState<Field>(null)
  const p: Profile = profile ?? {}
  const save = (patch: Partial<Profile>) => void setSettings({ profile: cleanProfile({ ...p, ...patch }) })
  const clear = (key: keyof Profile) => {
    const next = { ...p }
    delete next[key]
    void setSettings({ profile: cleanProfile(next) })
    setOpen(null)
  }
  const year = new Date().getFullYear()
  const yearRange: [number, number] = [year - PROFILE_BOUNDS.ageYears[1], year - PROFILE_BOUNDS.ageYears[0]]
  const value = (v: number | undefined, unit?: string) => (v != null ? <Num value={v} unit={unit} /> : t.notSetProfile)
  const sheetProps = (field: Exclude<Field, 'sex' | null>) => ({
    open: open === field,
    onOpenChange: (o: boolean) => setOpen(o ? field : null),
    allowDecimal: false,
    maxIntegerDigits: field === 'birthYear' ? 4 : 3,
    initial: p[field] != null ? String(p[field]) : '',
  })
  const clearButton = (field: keyof Profile) =>
    p[field] != null ? (
      <Button variant="ghost" block className="mt-2" onClick={() => clear(field)}>
        {t.clearValue}
      </Button>
    ) : null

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
      <NumberSheet
        {...sheetProps('birthYear')}
        title={t.birthYear}
        label={t.birthYear}
        grouping={false}
        validate={(v) => (Number.isInteger(v) && v >= yearRange[0] && v <= yearRange[1] ? null : t.invalidRange(yearRange[0], yearRange[1]))}
        onSave={(v) => save({ birthYear: v })}
      >
        {clearButton('birthYear')}
      </NumberSheet>
      <NumberSheet
        {...sheetProps('restingHr')}
        title={t.restingHr}
        label={t.restingHr}
        unit={t.bpm}
        validate={(v) => (v >= PROFILE_BOUNDS.restingHr[0] && v <= PROFILE_BOUNDS.restingHr[1] ? null : t.invalidRange(...PROFILE_BOUNDS.restingHr))}
        onSave={(v) => save({ restingHr: v })}
      >
        {clearButton('restingHr')}
      </NumberSheet>
      <NumberSheet
        {...sheetProps('maxHr')}
        title={t.maxHr}
        label={t.maxHr}
        unit={t.bpm}
        validate={(v) => (v >= PROFILE_BOUNDS.maxHr[0] && v <= PROFILE_BOUNDS.maxHr[1] ? null : t.invalidRange(...PROFILE_BOUNDS.maxHr))}
        onSave={(v) => save({ maxHr: v })}
      >
        {clearButton('maxHr')}
      </NumberSheet>
    </>
  )
}
