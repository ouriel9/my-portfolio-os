/**
 * Bodyweight: latest value + trend chart, quick log for today (NumberPad sheet →
 * repo.logBodyweight), and the entries list. Tapping an entry opens it in the same sheet
 * to correct the value or delete it (with undo); rows carry no icons of their own.
 */
import { useState } from 'react'
import { parseDayKey } from '@/core/dates'
import { deleteBodyweight, logBodyweight } from '@/core/repo'
import type { BodyweightEntry } from '@/core/types'
import { formatNumber, fromDisplay, toDisplay } from '@/core/units'
import { fmtDate, fmtRelativeDays, useLocale, useStrings } from '@/i18n'
import { useSettings } from '@/app/settings'
import { Button } from '@/ui/Button'
import { LineChart, type ActivePoint } from '@/ui/chart'
import { PlusIcon, TrashIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Section } from '@/ui/Section'
import { toastUndo } from '@/ui/Toaster'
import { useUnitLabel, useUnits } from '@/ui/units'
import { Weight } from '@/ui/Weight'
import { weekStartFor } from '../lib/weeks'
import { progressStrings } from '../strings'
import { Delta } from './Delta'
import { NumberSheet } from './NumberSheet'

const SHOWN = 5
const NOON = 12 * 36e5

export function BodyweightSection({ entries }: { entries: BodyweightEntry[] }) {
  const s = useStrings(progressStrings)
  const locale = useLocale()
  const settings = useSettings()
  const units = useUnits()
  const unit = useUnitLabel()
  const [sheet, setSheet] = useState(false)
  const [all, setAll] = useState(false)
  // The entry being edited keeps its subject while the sheet animates closed.
  const [edit, setEdit] = useState<{ entry: BodyweightEntry; open: boolean } | null>(null)

  const sorted = [...entries].sort((a, b) => (a.day < b.day ? -1 : 1))
  const latest = sorted[sorted.length - 1]
  const points = sorted.map((e) => ({ x: parseDayKey(e.day).getTime() + NOON, y: toDisplay(e.kg, units), data: e }))
  const fmtV = (v: number) => formatNumber(v, 1)
  const entryDate = (e: BodyweightEntry) =>
    fmtDate(parseDayKey(e.day).getTime(), locale, { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' })
  const validate = (n: number) => {
    const kg = fromDisplay(n, units)
    return Number.isFinite(kg) && kg >= 20 && kg <= 400 ? null : s.bwInvalid
  }

  const logButton = (
    <Button variant="ghost" icon={<PlusIcon weight="bold" />} onClick={() => setSheet(true)}>
      {s.logBw}
    </Button>
  )

  const sheetEl = (
    <NumberSheet
      open={sheet}
      onOpenChange={setSheet}
      title={s.bwSheetTitle}
      description={fmtDate(Date.now(), locale, { weekday: 'long', day: 'numeric', month: 'long' })}
      label={s.bwTitle}
      unit={unit}
      placeholder={latest ? formatNumber(toDisplay(latest.kg, units), 1) : undefined}
      step={units === 'kg' ? 0.1 : 0.2}
      maxDecimals={1}
      maxIntegerDigits={3}
      validate={validate}
      onSave={(n) => void logBodyweight(Math.round(fromDisplay(n, units) * 100) / 100)}
      saveLabel={s.saveBw}
    />
  )

  const editEl = edit && (
    <NumberSheet
      open={edit.open}
      onOpenChange={(o) => setEdit((v) => (v ? { ...v, open: o } : v))}
      title={s.editEntry(entryDate(edit.entry))}
      label={s.bwTitle}
      unit={unit}
      initial={formatNumber(toDisplay(edit.entry.kg, units), 1)}
      step={units === 'kg' ? 0.1 : 0.2}
      maxDecimals={1}
      maxIntegerDigits={3}
      validate={validate}
      onSave={(n) => void logBodyweight(Math.round(fromDisplay(n, units) * 100) / 100, edit.entry.day)}
      saveLabel={s.saveBw}
    >
      <Button
        variant="destructive"
        block
        className="mt-2"
        icon={<TrashIcon />}
        onClick={() => {
          const e = edit.entry
          setEdit({ entry: e, open: false })
          void deleteBodyweight(e.id)
          toastUndo(s.bwDeleted, () => void logBodyweight(e.kg, e.day))
        }}
      >
        {s.deleteEntry}
      </Button>
    </NumberSheet>
  )

  if (!latest) {
    return (
      <Section title={s.bwTitle}>
        <p className="text-body text-ink-2">{s.bwEmpty}</p>
        <Button variant="secondary" className="mt-4" icon={<PlusIcon weight="bold" />} onClick={() => setSheet(true)}>
          {s.logBw}
        </Button>
        {sheetEl}
      </Section>
    )
  }

  // Change over the last ~30 days (vs the newest entry at least 30 days older, else the first).
  const monthAgo = parseDayKey(latest.day).getTime() - 30 * 864e5
  const base = [...sorted].reverse().find((e) => parseDayKey(e.day).getTime() <= monthAgo) ?? sorted[0]
  const delta = toDisplay(latest.kg - base.kg, units)
  const sinceText = base === sorted[0] ? s.since(fmtDate(parseDayKey(base.day).getTime(), locale, { day: 'numeric', month: 'short' })) : s.deltaIn['1m']

  const readout = (active: ActivePoint<BodyweightEntry> | null) => {
    const e = active?.point.data ?? latest
    const t = parseDayKey(e.day).getTime()
    const days = Math.round((Date.now() - t) / 864e5)
    return (
      <div className="flex flex-col">
        <p className="h-5 text-caption text-ink-2">
          {days <= 6 ? fmtRelativeDays(t, locale) : fmtDate(t, locale, { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' })}
        </p>
        <div className="mt-1 flex h-10 items-end">
          <Weight kg={e.kg} size="num" condensed className="font-bold text-ink" />
        </div>
        <div className="mt-1 h-5 text-caption text-ink-2">
          {!active && sorted.length > 1 && <Delta value={delta} text={formatNumber(Math.abs(delta), 1)} unit={unit} suffix={sinceText} />}
          {active?.prev?.data && (
            <Delta
              value={toDisplay(e.kg - active.prev.data.kg, units)}
              text={formatNumber(Math.abs(toDisplay(e.kg - active.prev.data.kg, units)), 1)}
              unit={unit}
              suffix={s.vsPrev}
            />
          )}
        </div>
      </div>
    )
  }

  const list = [...sorted].reverse()
  const visible = all ? list : list.slice(0, SHOWN)

  return (
    <Section>
      {/* Own heading row: title and action wrap instead of overlapping at large text sizes. */}
      <div className="mb-3 flex flex-wrap items-end justify-between gap-x-3">
        <h2 className="min-w-0 break-words text-title text-ink">{s.bwTitle}</h2>
        <div className="-mb-2 -me-3 ms-auto">{logButton}</div>
      </div>
      <LineChart
        points={points}
        label={s.bwChart}
        unit={unit}
        height={136}
        weekStartsOn={weekStartFor(locale, settings.weekStartsOn)}
        formatTick={(v) => formatNumber(v, 1)}
        formatValue={(v) => `${fmtV(v)} ${unit}`}
        readout={readout}
        // Weigh-ins, not workouts; and day-to-day noise never fills the plot.
        sparseNote={{ one: s.bwOnePoint, two: s.bwTwoPoints }}
        minSpan={toDisplay(2, units)}
      />
      <div className="-mx-4 mt-6">
        <ListGroup
          title={s.bwEntries}
          footer={
            list.length > SHOWN ? (
              <Button variant="ghost" className="-ms-4" onClick={() => setAll((v) => !v)}>
                {all ? s.showLess : s.showAll(list.length)}
              </Button>
            ) : undefined
          }
        >
          {visible.map((e) => (
            <ListRow
              key={e.id}
              size="md"
              label={entryDate(e)}
              detail={<Weight kg={e.kg} className="text-ink" />}
              onClick={() => setEdit({ entry: e, open: true })}
            />
          ))}
        </ListGroup>
      </div>
      {sheetEl}
      {editEl}
    </Section>
  )
}

