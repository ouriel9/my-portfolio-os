/**
 * The type block of the log form (§6.1, §10.1 row 3), one per catalog type, duration included so
 * each type reads in its own order:
 *  - run: distance · duration · pace (any two fill the third; the filled one has a dashed border),
 *    the pace typed as a pace or as a speed (owner answer on decisions 8 and 15: either is input);
 *  - treadmill: duration, then speed / pace (either one, per segment), incline and "+ Segment",
 *    and the distance on the display;
 *  - tennis: singles / doubles (required) · match / practice · court time · score (by sets, TennisScoreInput) ·
 *    result (suggested from the score until the lifter picks one);
 *  - jump rope: duration · rounds · skips · work time · double-unders;
 *  - other: label (required) · intensity · duration · distance.
 * Numbers are typed in display units (km / mi, km/h / mph) and stored canonical by the draft.
 */
import { useRef, type ReactNode } from 'react'
import { fromDisplayDistance, fromDisplaySpeed, toDisplayDistance, toDisplaySpeed, DISTANCE_UNIT_LABEL, SPEED_UNIT_LABEL } from '@/core/distance'
import { activityTypeOf } from '@/core/kinds'
import { parseScore, suggestResult } from '@/core/tennisScore'
import type { ActivityIntensity, DistanceUnit, SpeedUnit } from '@/core/types'
import { activityDefOf, INTENSITIES, INTENSITY_NAMES, TENNIS_RESULT_NAMES, TENNIS_RESULTS, type TennisResult } from '@/data/activities'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { IconButton } from '@/ui/IconButton'
import { PlusIcon, XIcon } from '@/ui/icons'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Switch } from '@/ui/Switch'
import { TextField } from '@/ui/TextField'
import { ActivityDuration, paceFromUnit, paceInUnit } from '../format'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import {
  addDraftSegment,
  removeDraftSegment,
  setDuration,
  setRunField,
  setSegment,
  type ActivityDraft,
} from '../lib/draft'
import type { ActivityIssue, ActivityIssueField } from '../lib/validate'
import { activityStrings } from '../strings'
import { ChoiceChips, ClockField, NumberField, WarningLine, type ClockPart } from './fields'
import { TennisScoreInput } from './TennisScoreInput'

export interface TypeFieldsProps {
  d: ActivityDraft
  update: (fn: (d: ActivityDraft) => ActivityDraft) => void
  /** Errors are shown only after a save attempt; warnings always. */
  errors: readonly ActivityIssue[]
  warnings: readonly ActivityIssue[]
  /** The words of an issue. */
  message: (i: ActivityIssue) => ReactNode
  distanceUnit: DistanceUnit
  /** The speed unit of this entry (the treadmill's switch changes it for this entry only). */
  speedUnit: SpeedUnit
  onSpeedUnitChange: (u: SpeedUnit) => void
  /** An imported activity: the device's fields (time, distance, pace, elevation, segments) are shown, not editable (§7.5 rule 3). */
  locked?: boolean
  /** A new entry: one-tap durations under the duration field (the type's last one, then its presets). */
  durationChips?: readonly number[]
}

/** The duration's parts per type: seconds where a pace depends on them. */
export function durationParts(type: string): readonly ClockPart[] {
  const t = activityTypeOf({ type })
  if (t === 'run' || t === 'treadmill') return ['h', 'm', 's']
  if (t === 'jump-rope') return ['m', 's']
  return ['h', 'm']
}

const firstOf = (list: readonly ActivityIssue[], field: ActivityIssueField, segment?: number) =>
  list.find((i) => i.field === field && (segment === undefined ? i.segment === undefined : i.segment === segment))

export function TypeFields(p: TypeFieldsProps) {
  const t = activityTypeOf(p.d)
  if (t === 'run') return <RunFields {...p} />
  if (t === 'treadmill') return <TreadmillFields {...p} />
  if (t === 'tennis') return <TennisFields {...p} />
  if (t === 'jump-rope') return <RopeFields {...p} />
  return <OtherFields {...p} />
}

function useParts() {
  const t = useStrings(activityStrings)
  return { h: t.hours, m: t.minutes, s: t.seconds } as const
}

function DurationInput({ d, update, errors, warnings, message, label, locked, durationChips }: TypeFieldsProps & { label?: string }) {
  const t = useStrings(activityStrings)
  const parts = useParts()
  const err = firstOf(errors, 'duration')
  const warn = firstOf(warnings, 'duration')
  const segs = d.segments.length > 1
  const field = (
    <ClockField
      label={label ?? t.duration}
      value={d.durationSec}
      onChange={(v) => update((x) => setDuration(x, v))}
      parts={durationParts(d.type)}
      partLabels={parts}
      error={err && message(err)}
      warning={warn && message(warn)}
      derived={segs}
      hint={segs ? t.segmentsHint : undefined}
      readOnly={locked}
    />
  )
  if (!durationChips?.length || locked || segs) return field
  return (
    <div className="flex flex-col gap-2">
      {field}
      {/* V3-WORKOUT-UX §3.16: the usual lengths in one tap (the field above stays typeable). */}
      <div role="group" aria-label={t.durationChipsLabel} className="flex flex-wrap gap-2">
        {durationChips.map((sec) => {
          const on = d.durationSec === sec
          return (
            <button
              key={sec}
              type="button"
              aria-pressed={on}
              onClick={() => {
                select()
                update((x) => setDuration(x, sec))
              }}
              className={cn(
                'press inline-flex h-11 shrink-0 items-center justify-center rounded-full px-4 text-label outline-offset-2 transition-colors duration-fast select-none',
                on ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
              )}
            >
              <ActivityDuration seconds={sec} />
            </button>
          )
        })}
      </div>
    </div>
  )
}

function DistanceInput({ d, update, warnings, message, distanceUnit, label, run, locked }: TypeFieldsProps & { label?: string; run?: boolean }) {
  const { locale } = useL()
  const t = useStrings(activityStrings)
  const warn = firstOf(warnings, 'distance')
  const derived = run && d.distanceM != null && derivedRunField(d) === 'distance'
  return (
    <NumberField
      label={label ?? t.distance}
      value={d.distanceM != null ? toDisplayDistance(d.distanceM, distanceUnit) : null}
      onChange={(v) => update((x) => (run ? setRunField(x, 'distance', v != null ? fromDisplayDistance(v, distanceUnit) : null) : { ...x, distanceM: v != null ? fromDisplayDistance(v, distanceUnit) : null }))}
      unit={DISTANCE_UNIT_LABEL[distanceUnit][locale]}
      decimals={2}
      max={500}
      warning={warn && message(warn)}
      trailing={derived ? <span className="text-caption text-ink-3">{t.calculated}</span> : undefined}
      readOnly={locked}
    />
  )
}

/** The run field filled from the other two: the one the lifter edited least recently, when all three are set. */
function derivedRunField(d: ActivityDraft): 'distance' | 'duration' | 'pace' | null {
  if (d.distanceM == null || d.durationSec == null || d.paceSecPerKm == null) return null
  const recent = d.runEdits.slice(0, 2)
  return (['distance', 'duration', 'pace'] as const).find((f) => !recent.includes(f)) ?? null
}

/** "קצב (דק׳ לק״מ)" / "Pace (min/km)": half a row at 360 px, so the unit sits with the label, not after the boxes. */
function PaceLabel({ unit }: { unit: DistanceUnit }) {
  const { locale } = useL()
  const t = useStrings(activityStrings)
  return <>{t.paceLabel(DISTANCE_UNIT_LABEL[unit][locale])}</>
}

/* ───────────────────────── Run ───────────────────────── */

function RunFields(p: TypeFieldsProps) {
  const { d, update, distanceUnit, speedUnit } = p
  const { locale } = useL()
  const t = useStrings(activityStrings)
  const parts = useParts()
  const derived = derivedRunField(d)
  const durationErr = firstOf(p.errors, 'duration')
  const durationWarn = firstOf(p.warnings, 'duration')
  return (
    <>
      <DistanceInput {...p} run />
      <ClockField
        label={t.duration}
        value={d.durationSec}
        onChange={(v) => update((x) => setRunField(x, 'duration', v))}
        parts={['h', 'm', 's']}
        partLabels={parts}
        error={durationErr && p.message(durationErr)}
        warning={durationWarn && p.message(durationWarn)}
        derived={derived === 'duration'}
        trailing={derived === 'duration' ? <span className="text-caption text-ink-3">{t.calculated}</span> : undefined}
        readOnly={p.locked}
      />
      {/* Pace or speed: one value typed either way, the other follows (as on the treadmill). */}
      <div className="grid grid-cols-2 gap-3">
        <ClockField
          // Half a row: "calculated" sits with the label, not at the cell's end next to "Speed".
          label={
            <>
              <PaceLabel unit={distanceUnit} />
              {derived === 'pace' && <span className="ms-2 text-caption text-ink-3">{t.calculated}</span>}
            </>
          }
          value={d.paceSecPerKm != null ? paceInUnit(d.paceSecPerKm, distanceUnit) : null}
          onChange={(v) => update((x) => setRunField(x, 'pace', v != null ? paceFromUnit(v, distanceUnit) : null))}
          parts={['m', 's']}
          partLabels={parts}
          derived={derived === 'pace'}
          readOnly={p.locked}
        />
        <NumberField
          label={t.speed}
          decimals={1}
          max={40}
          value={d.paceSecPerKm ? toDisplaySpeed(3600 / d.paceSecPerKm, speedUnit) : null}
          onChange={(v) => update((x) => setRunField(x, 'pace', v ? 3600 / fromDisplaySpeed(v, speedUnit) : null))}
          unit={SPEED_UNIT_LABEL[speedUnit][locale]}
          derived={derived === 'pace'}
          readOnly={p.locked}
        />
      </div>
      <NumberField
        label={t.elevation}
        size="md"
        integer
        max={9000}
        value={d.elevationGainM}
        onChange={(v) => update((x) => ({ ...x, elevationGainM: v }))}
        unit={t.metres}
        readOnly={p.locked}
      />
    </>
  )
}

/* ───────────────────────── Treadmill ───────────────────────── */

function TreadmillFields(p: TypeFieldsProps) {
  const { d, update, distanceUnit } = p
  const { locale } = useL()
  const t = useStrings(activityStrings)
  const parts = useParts()
  // The speed unit can change per entry (the form keeps it); the stored value stays km/h.
  const { speedUnit, onSpeedUnitChange: setSpeedUnit } = p
  const multi = d.segments.length > 1
  return (
    <>
      <DurationInput {...p} />
      <div className="flex flex-col gap-4">
        <div className="flex items-center justify-between gap-3">
          <span className="text-label text-ink-2">{multi ? t.segments : t.speedUnit}</span>
          <SegmentedControl
            label={t.speedUnit}
            size="md"
            block={false}
            value={speedUnit}
            onValueChange={setSpeedUnit}
            options={(['kmh', 'mph'] as const).map((u) => ({ value: u, label: SPEED_UNIT_LABEL[u][locale] }))}
          />
        </div>
        {d.segments.map((s, i) => {
          const speedWarn = firstOf(p.warnings, 'speed', i)
          const inclineWarn = firstOf(p.warnings, 'incline', i)
          const incomplete = firstOf(p.warnings, 'segments', i)
          const body = (
            <div className="grid grid-cols-2 gap-3">
              <NumberField
                label={t.speed}
                size="md"
                decimals={1}
                max={40}
                value={s.speedKmh != null ? toDisplaySpeed(s.speedKmh, speedUnit) : null}
                onChange={(v) => update((x) => setSegment(x, i, { speedKmh: v != null ? fromDisplaySpeed(v, speedUnit) : null }))}
                unit={SPEED_UNIT_LABEL[speedUnit][locale]}
                readOnly={p.locked}
              />
              <ClockField
                label={<PaceLabel unit={distanceUnit} />}
                value={s.speedKmh ? paceInUnit(3600 / s.speedKmh, distanceUnit) : null}
                onChange={(v) => update((x) => setSegment(x, i, { speedKmh: v ? 3600 / paceFromUnit(v, distanceUnit) : null }))}
                parts={['m', 's']}
                partLabels={parts}
                readOnly={p.locked}
              />
              <NumberField
                label={t.incline}
                size="md"
                decimals={1}
                min={-30}
                max={60}
                value={s.inclinePct}
                onChange={(v) => update((x) => setSegment(x, i, { inclinePct: v }))}
                unit={t.inclineUnit}
                readOnly={p.locked}
              />
              {multi && (
                <ClockField
                  label={t.duration}
                  value={s.durationSec}
                  onChange={(v) => update((x) => setSegment(x, i, { durationSec: v }))}
                  parts={['m', 's']}
                  partLabels={parts}
                  readOnly={p.locked}
                />
              )}
              {(speedWarn || inclineWarn || incomplete) && (
                <div className="col-span-2 flex flex-col gap-1">
                  {[speedWarn, inclineWarn, incomplete].filter(Boolean).map((w, k) => (
                    <WarningText key={k}>{p.message(w!)}</WarningText>
                  ))}
                </div>
              )}
            </div>
          )
          if (!multi) return <div key={i}>{body}</div>
          return (
            <section key={i} aria-label={t.segment(i + 1)} className="flex flex-col gap-3 rounded-lg bg-surface p-3 ring-1 ring-line">
              <div className="flex items-center justify-between gap-2">
                <h3 className="text-label text-ink">{t.segment(i + 1)}</h3>
                {!p.locked && <IconButton label={t.removeSegment(i + 1)} icon={<XIcon />} size="sm" onClick={() => update((x) => removeDraftSegment(x, i))} />}
              </div>
              {body}
            </section>
          )
        })}
        {!p.locked && (
          <Button variant="secondary" icon={<PlusIcon />} aria-label={t.addSegmentLabel} onClick={() => update(addDraftSegment)} className="self-start">
            {t.addSegment}
          </Button>
        )}
      </div>
      <DistanceInput {...p} label={t.distanceDisplay} />
    </>
  )
}

/** A segment's soft warning: the same icon and words as every other field's (never colour alone). */
function WarningText({ children }: { children: ReactNode }) {
  return <WarningLine>{children}</WarningLine>
}

/* ───────────────────────── Tennis ───────────────────────── */

function TennisFields(p: TypeFieldsProps) {
  const { d, update } = p
  const { locale } = useL()
  const t = useStrings(activityStrings)
  const def = activityDefOf(d)
  const variantErr = firstOf(p.errors, 'variant')
  // The result follows the score until the lifter picks one (a stored result counts as picked).
  const resultPicked = useRef(d.result != null)
  return (
    <>
      <ChoiceChips
        label={t.variant}
        value={d.variant}
        options={def.variants.map((v) => ({ value: v.id, label: v.name[locale] }))}
        onChange={(v) => update((x) => ({ ...x, variant: v }))}
        error={variantErr && p.message(variantErr)}
      />
      <ChoiceChips label={t.mode} value={d.mode} deselectable options={def.modes.map((m) => ({ value: m.id, label: m.name[locale] }))} onChange={(v) => update((x) => ({ ...x, mode: v }))} />
      <DurationInput {...p} label={t.courtTime} />
      <TennisScoreInput
        value={d.score}
        onChange={(score) => update((x) => ({ ...x, score, ...(resultPicked.current ? {} : { result: suggestResult(parseScore(score)) }) }))}
      />
      <ChoiceChips<TennisResult>
        label={t.result}
        value={d.result}
        deselectable
        options={TENNIS_RESULTS.map((r) => ({ value: r, label: TENNIS_RESULT_NAMES[r][locale] }))}
        onChange={(v) => {
          resultPicked.current = true
          update((x) => ({ ...x, result: v }))
        }}
      />
    </>
  )
}

/* ───────────────────────── Jump rope ───────────────────────── */

function RopeFields(p: TypeFieldsProps) {
  const { d, update } = p
  const t = useStrings(activityStrings)
  const parts = useParts()
  const workWarn = firstOf(p.warnings, 'workTime')
  const skipsWarn = firstOf(p.warnings, 'skips')
  return (
    <>
      <DurationInput {...p} />
      <div className="grid grid-cols-2 gap-3">
        <NumberField label={t.rounds} size="md" integer max={200} value={d.rounds} onChange={(v) => update((x) => ({ ...x, rounds: v }))} />
        <NumberField label={t.skips} size="md" integer max={100000} value={d.skips} onChange={(v) => update((x) => ({ ...x, skips: v }))} />
      </div>
      {skipsWarn && <WarningText>{p.message(skipsWarn)}</WarningText>}
      <ClockField
        label={t.workTime}
        value={d.workSec}
        onChange={(v) => update((x) => ({ ...x, workSec: v }))}
        parts={['m', 's']}
        partLabels={parts}
        hint={t.workTimeHint}
        warning={workWarn && p.message(workWarn)}
      />
      <label className="flex min-h-11 items-center justify-between gap-3">
        <span className="text-body text-ink">{t.doubleUnders}</span>
        <Switch checked={d.doubleUnders} onCheckedChange={(v) => update((x) => ({ ...x, doubleUnders: v }))} />
      </label>
    </>
  )
}

/* ───────────────────────── Other ───────────────────────── */

function OtherFields(p: TypeFieldsProps) {
  const { d, update } = p
  const { locale } = useL()
  const t = useStrings(activityStrings)
  const labelErr = firstOf(p.errors, 'label')
  const known = d.type === 'other'
  return (
    <>
      {known && (
        <TextField
          label={t.label}
          size="lg"
          value={d.label}
          placeholder={t.labelPlaceholder}
          maxLength={40}
          dir="auto"
          error={labelErr && p.message(labelErr)}
          onValueChange={(v) => update((x) => ({ ...x, label: v }))}
        />
      )}
      {known && (
        <ChoiceChips<ActivityIntensity>
          label={t.intensity}
          value={d.intensity}
          deselectable
          options={INTENSITIES.map((v) => ({ value: v, label: INTENSITY_NAMES[v][locale] }))}
          onChange={(v) => update((x) => ({ ...x, intensity: v }))}
        />
      )}
      <DurationInput {...p} />
      {known && <DistanceInput {...p} label={t.distanceOptional} />}
    </>
  )
}
