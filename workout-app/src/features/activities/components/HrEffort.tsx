/**
 * 3.1.0 (V3-SPEC §18.3): the effort from heart rate on screen.
 *  - `EffortGroup`: the activity detail's effort group. With heart rate (tennis first, any activity
 *    with a series too): "מאמץ לפי דופק" with the number, its CR-10 word, the zones bar and what
 *    counts toward the weekly load; the rating by feel on its own row next to it (never merged); the
 *    load; and a short honest footer on how it was worked out. Without a series it is the v3 group.
 *  - `ListEffort`: the item a list row shows where a rating would be.
 *  - `HrZonesBar`: the share of the readings in zones 1–5 as one bar (the numbers are in its label
 *    and in the heart-rate group's zone rows below, so the bar is never the only way to read them).
 */
import { percentText } from '@/core/units'
import { useState, type ReactNode } from 'react'
import { countedEffort, type HrEffortOk, type HrEffortResult } from '@/core/hrEffort'
import { effortWord, effortWordNear, isEffort } from '@/core/effort'
import type { Activity } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Interp } from '@/features/programs/components/Interp'
import { TennisHrSetupSheet } from '@/features/imports/components/TennisHrSetup'
import { Duration } from '@/ui/Duration'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { hrEffortStrings } from '../hrEffortStrings'
import { familyOf } from '../lib/stats'

/** Ink share per zone (1 → 5): a sequential ramp of the one accent, light to full. */
const ZONE_INK = [22, 38, 56, 76, 100] as const

/** Minutes in a zone: "0 min" when there was none (Duration reads anything under a minute as "under a minute"). */
function ZoneMinutes({ seconds }: { seconds: number }) {
  const c = useStrings(common)
  return seconds > 0 ? <Duration seconds={seconds} format="minutes" /> : <Num value={0} unit={c.min} />
}

/** "≈5" for an approximate effort, "5" otherwise (an LTR run inside <Num>). */
const shown = (hr: HrEffortOk) => `${hr.approximate ? '≈' : ''}${hr.effort}`

export function HrZonesBar({ hr, className }: { hr: Pick<HrEffortOk, 'zoneSec' | 'belowSec' | 'hrSec'>; className?: string }) {
  const t = useStrings(hrEffortStrings)
  const total = Math.max(1, hr.hrSec)
  const parts = [...(hr.belowSec > 0 ? [t.zoneBelow(Math.round(hr.belowSec / 60))] : []), ...hr.zoneSec.map((s, i) => t.zonePart(i + 1, Math.round(s / 60)))].join(', ')
  return (
    <span role="img" aria-label={t.zonesAria(parts)} className={className ?? 'flex h-2.5 w-full gap-px overflow-hidden rounded-full bg-sunk'}>
      {/* The time below zone 1 first, as the bare track, so the bar runs easy → hard from the start. */}
      {hr.belowSec > 0 && <span className="block h-full" style={{ inlineSize: `${(hr.belowSec / total) * 100}%` }} />}
      {hr.zoneSec.map((s, i) =>
        s > 0 ? (
          <span
            key={i}
            className="block h-full first:rounded-s-full last:rounded-e-full"
            style={{ inlineSize: `${(s / total) * 100}%`, backgroundColor: `color-mix(in oklab, var(--color-ink) ${ZONE_INK[i]}%, transparent)` }}
          />
        ) : null,
      )}
    </span>
  )
}

/** The footer: how the number was worked out, in a few honest sentences. */
function HowLine({ hr, racket }: { hr: HrEffortOk; racket: boolean }) {
  const t = useStrings(hrEffortStrings)
  const n = (v: number | null) => <Num value={v} />
  const method =
    hr.maxSource === 'age' ? (
      <Interp text={t.howAge} values={{ max: n(hr.maxHr) }} />
    ) : hr.basis === 'reserve' ? (
      <Interp text={t.howReserve} values={{ range: <Num value={`${hr.restingHr}–${hr.maxHr}`} /> }} />
    ) : (
      <Interp text={t.howMax} values={{ max: n(hr.maxHr) }} />
    )
  const parts: ReactNode[] = [method]
  if (racket) parts.push(t.howWrist)
  if (hr.notes.includes('gaps')) parts.push(<Interp text={t.howGaps} values={{ p: <Num value={percentText(Math.round((1 - hr.coverage) * 100))} /> }} />)
  if (hr.notes.includes('sparse')) parts.push(t.howSparse)
  if (hr.notes.includes('max-exceeded')) parts.push(t.howMaxLow)
  parts.push(t.howRule)
  return (
    <>
      {parts.map((p, i) => (
        <span key={i}>
          {i > 0 ? ' ' : ''}
          {p}
        </span>
      ))}
    </>
  )
}

/** The effort group of an activity's detail page. `hr`: null without a heart-rate series. */
export function EffortGroup({ activity: a, hr, className }: { activity: Activity; hr: HrEffortResult | null; className?: string }) {
  const t = useStrings(hrEffortStrings)
  const { locale } = useL()
  const [setupOpen, setSetupOpen] = useState(false)
  const tennis = a.type === 'tennis'
  const racket = familyOf(a) === 'racket'
  const feel = isEffort(a.effort) ? a.effort : null
  const counted = countedEffort(feel, hr, a.durationSec)
  const withHr = hr != null || tennis
  const ok = hr?.status === 'ok' ? hr : null
  const missing = hr?.status === 'none' ? hr.reason : hr == null && tennis ? 'no-hr' : null
  const fixable = missing === 'no-max' || (tennis && missing === 'no-hr')
  // An entry with an average (typed, or a summary-only import) has heart rate, just not over time.
  const missingText = missing === 'no-hr' && (a.hrAvg != null || a.hrMax != null) ? t.missing['avg-only'] : missing ? t.missing[missing] : undefined

  // The rating by feel as it was given: its word only on an anchor, like the rating chips (§6.4).
  const feelWord = feel != null ? effortWord(feel, locale) : null
  const feelDetail =
    feel != null ? (
      <span className="text-ink">
        <Num value={feel} />
        {feelWord ? ` · ${feelWord}` : ''}
      </span>
    ) : (
      t.notRated
    )

  return (
    <>
      <ListGroup title={t.title} className={className} footer={ok ? <HowLine hr={ok} racket={racket} /> : undefined}>
        {withHr &&
          (ok ? (
            <li className="flex flex-col gap-2 px-4 py-3" data-testid="hr-effort">
              <div className="flex flex-wrap items-baseline justify-between gap-x-3">
                <span className="text-body text-ink">{t.hrEffort}</span>
                <span className="text-body text-ink" aria-label={t.listHrAria(ok.effort, ok.approximate)}>
                  <Num value={shown(ok)} className="text-num font-bold num-condensed" />
                  <span className="text-ink-2"> · {effortWordNear(ok.effort, locale)}</span>
                  {ok.approximate && <span className="sr-only"> ({t.approxLabel})</span>}
                </span>
              </div>
              <HrZonesBar hr={ok} />
              <p className="text-caption text-ink-2">
                <Interp text={t.zonesHard} values={{ t: <ZoneMinutes seconds={ok.zoneSec[3] + ok.zoneSec[4]} /> }} />
              </p>
            </li>
          ) : (
            <ListRow size="md" label={t.hrEffort} description={missingText} detail={<Num value={null} />} />
          ))}
        <ListRow size="md" label={withHr ? t.byFeel : t.title} detail={feelDetail} />
        {counted?.load != null && (
          <ListRow
            size="md"
            label={t.load}
            description={withHr && ok ? `${t.loadHelp} · ${counted.basis === 'hr' ? t.countedHr : t.countedFeel}` : t.loadHelp}
            detail={<Num value={Math.round(counted.load)} className="text-ink" />}
          />
        )}
        {fixable && <ListRow size="md" label={t.setupOpen} chevron onClick={() => setSetupOpen(true)} />}
      </ListGroup>
      {fixable && <TennisHrSetupSheet open={setupOpen} onOpenChange={setSetupOpen} />}
    </>
  )
}

/** The effort item of a list row: the heart-rate effort where a rating would be, both when both exist. */
export function ListEffort({ activity: a, hr }: { activity: Pick<Activity, 'effort'>; hr: HrEffortResult | null | undefined }) {
  const t = useStrings(hrEffortStrings)
  const feel = isEffort(a.effort) ? a.effort : null
  const ok = hr?.status === 'ok' ? hr : null
  if (feel == null && !ok) return null
  const h = ok ? <Num value={shown(ok)} /> : null
  if (feel != null && ok) return <Interp text={t.listBoth} values={{ n: <Num value={feel} />, h }} />
  if (ok) return <Interp text={t.listHr} values={{ h }} />
  return <Interp text={t.listFeel} values={{ n: <Num value={feel} /> }} />
}

