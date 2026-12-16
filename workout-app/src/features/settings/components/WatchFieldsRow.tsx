/**
 * 3.2.0 (requests §10, §15; DECISIONS D55, D56): Settings › Watch and controls › Watch fields.
 *
 * One row (its description lists the fields that are on) opens a sheet with a small preview of the
 * watch during a set, the top-line fields with a switch and their order (up / down), and the fields
 * that have a place of their own (the time of day, the zone beside the heart rate, the sync dot).
 * The list is `Settings.watchFields`; the watch gets it as `wf` with the workout state.
 */
import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import type { WatchFieldId } from '@/core/types'
import { DEFAULT_WATCH_FIELDS, moveWatchField, PLACED_FIELDS, toggleWatchField, WATCH_FIELDS } from '@/core/watchFields'
import { useStrings } from '@/i18n'
import { IconButton, Sheet, Switch } from '@/ui'
import { ArrowCounterClockwiseIcon, CaretDownIcon, CaretUpIcon, HeartIcon, SlidersHorizontalIcon, TimerIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { watchStrings } from '../watchStrings'

type T = (typeof watchStrings)['en']

const ORDERED = WATCH_FIELDS.filter((f) => !PLACED_FIELDS.includes(f))
/** The watch's top line holds at most three groups (MainView.TOP_MAX). */
const TOP_MAX = 3

export function WatchFieldsRow() {
  const t = useStrings(watchStrings)
  const s = useSettings()
  const [open, setOpen] = useState(false)
  const fields = s.watchFields
  // As the screen reads: the time, the top line in its order, then the zone and the sync dot.
  const shown = [...fields.filter((f) => f === 'time'), ...fields.filter((f) => ORDERED.includes(f)), ...(['zone', 'sync'] as const).filter((f) => fields.includes(f))]
  const summary = shown.length ? shown.map((f) => t.fieldNames[f]).join(' · ') : t.fieldsNone
  return (
    <>
      <ListRow icon={<SlidersHorizontalIcon />} label={t.fields} description={summary} chevron onClick={() => setOpen(true)} />
      <Sheet open={open} onOpenChange={setOpen} title={t.fields} description={t.fieldsHelp}>
        <WatchFieldsEditor t={t} fields={fields} />
      </Sheet>
    </>
  )
}

function WatchFieldsEditor({ t, fields }: { t: T; fields: readonly WatchFieldId[] }) {
  const save = (watchFields: WatchFieldId[]) => void setSettings({ watchFields })
  const on = fields.filter((f) => ORDERED.includes(f))
  const off = ORDERED.filter((f) => !fields.includes(f))
  const isDefault = fields.length === DEFAULT_WATCH_FIELDS.length && fields.every((f, i) => f === DEFAULT_WATCH_FIELDS[i])

  return (
    <div className="flex flex-col gap-6 pb-2">
      <WatchPreview t={t} fields={fields} />
      <ListGroup title={t.fieldsTop} footer={t.fieldsTopFooter}>
        {on.map((f, i) => (
          <ListRow
            key={f}
            label={t.fieldNames[f]}
            description={t.fieldHints[f]}
            trailing={
              <span className="flex shrink-0 items-center">
                <IconButton
                  size="sm"
                  label={t.fieldUp(t.fieldNames[f])}
                  icon={<CaretUpIcon />}
                  disabled={i === 0}
                  onClick={() => save(moveWatchField(fields, f, -1))}
                />
                <IconButton
                  size="sm"
                  label={t.fieldDown(t.fieldNames[f])}
                  icon={<CaretDownIcon />}
                  disabled={i === on.length - 1}
                  onClick={() => save(moveWatchField(fields, f, 1))}
                />
                <Switch className="ms-1" label={t.fieldNames[f]} checked onCheckedChange={(v) => save(toggleWatchField(fields, f, v))} />
              </span>
            }
          />
        ))}
        {off.map((f) => (
          <ListRow
            key={f}
            label={t.fieldNames[f]}
            description={t.fieldHints[f]}
            switch={{ checked: false, onCheckedChange: (v) => save(toggleWatchField(fields, f, v)) }}
          />
        ))}
      </ListGroup>
      <ListGroup title={t.fieldsPlaced}>
        {PLACED_FIELDS.map((f) => (
          <ListRow
            key={f}
            label={t.fieldNames[f]}
            description={t.fieldHints[f]}
            switch={{ checked: fields.includes(f), onCheckedChange: (v) => save(toggleWatchField(fields, f, v)) }}
          />
        ))}
      </ListGroup>
      {!isDefault && (
        <ListGroup>
          <ListRow icon={<ArrowCounterClockwiseIcon />} label={t.fieldsReset} onClick={() => save([...DEFAULT_WATCH_FIELDS])} />
        </ListGroup>
      )}
    </div>
  )
}

/**
 * The watch during a set, drawn small: the status row (the time, the recording dot, the sync dot),
 * the top line (the first fields that fit, as MainView.topFields: never squeezed, a group that does
 * not fit is left out), the set's clock, the exercise and its load. Always dark, as the watch is.
 */
function WatchPreview({ t, fields }: { t: T; fields: readonly WatchFieldId[] }) {
  const w = t.fieldsSample
  const zone = fields.includes('zone')
  const group: Partial<Record<WatchFieldId, ReactNode>> = {
    set: `${w.set} 2/4`,
    hr: (
      <>
        <HeartIcon weight="fill" className="inline size-2.5 align-[-1px]" /> 142{zone && <span className="text-[#8a8a8a]"> Z3</span>}
      </>
    ),
    exercise: `${w.exercise} 3/6`,
    elapsed: (
      <>
        <TimerIcon weight="bold" className="inline size-2.5 align-[-1px]" /> 10:40
      </>
    ),
    kcal: `186 ${w.kcal}`,
    prev: `${w.prev} 80 × 9`,
  }
  const groups = fields.filter((f) => group[f] != null).slice(0, TOP_MAX)
  const key = groups.join(',')
  // Drop the last group while the line overflows (measured, as the watch measures its row).
  const [fit, setFit] = useState({ key, n: groups.length })
  const n = fit.key === key ? fit.n : groups.length
  const line = useRef<HTMLDivElement>(null)
  useLayoutEffect(() => {
    const el = line.current
    if (el && n > 0 && el.scrollWidth > el.clientWidth + 1) setFit({ key, n: n - 1 })
  }, [key, n])

  return (
    <figure className="flex flex-col items-center gap-2">
      <div
        aria-hidden
        className="relative grid size-44 place-items-center overflow-hidden rounded-full border-[6px] border-[#2a2a2a] bg-[#000] text-[#fff] shadow-[0_0_0_1px_rgba(0,0,0,0.25)]"
        data-testid="watch-preview"
      >
        <div className="absolute inset-x-0 top-[9%] flex items-center justify-center gap-1.5 text-[10px] leading-none text-[#9a9a9a] tabular-nums">
          <span className="size-1.5 rounded-full bg-[#e5484d]" />
          {fields.includes('time') && <span dir="ltr">18:42</span>}
          {fields.includes('sync') && <span className="size-1.5 rounded-full border border-[#f5a524]" />}
        </div>
        <div
          ref={line}
          className="absolute inset-x-[16%] top-[22%] flex justify-center gap-1 overflow-hidden whitespace-nowrap text-[11px] leading-none text-[#c8c8c8] tabular-nums"
          data-testid="watch-preview-line"
        >
          {groups.slice(0, n).map((f, i) => (
            <span key={f} className="flex gap-1">
              {i > 0 && <span>·</span>}
              <bdi>{group[f]}</bdi>
            </span>
          ))}
        </div>
        <div className="flex flex-col items-center pt-3">
          <span dir="ltr" className="text-[40px] font-semibold leading-none tabular-nums">
            0:24
          </span>
          <span className="mt-1.5 text-[12px] leading-tight">{w.exName}</span>
          <span className="text-[11px] leading-tight text-[#9a9a9a]">{w.load}</span>
        </div>
      </div>
      <figcaption className="text-caption text-ink-2">{t.fieldsPreview}</figcaption>
    </figure>
  )
}
