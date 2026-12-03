/**
 * One exercise of the active session: name (→ technique), target, rest chip, ⋯,
 * sticky note + machine setup, progression hint, the set grid and "Add set".
 * Owns the exercise's live queries (last sessions, full history) and registers
 * the derived data (ghosts, previous, PRs) with the page for event handlers.
 */
import { useLayoutEffect, useMemo } from 'react'
import { useExerciseSets, useRecentExerciseSessions } from '@/app/hooks'
import { useSettings } from '@/app/settings'
import { inferIncrementKg, suggestNext, type Suggestion } from '@/core/progression'
import { traitsOf } from '@/core/stats'
import type { ExerciseDef, ExercisePrefs, SessionExercise, WorkoutSet } from '@/core/types'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { Duration } from '@/ui/Duration'
import { IconButton } from '@/ui/IconButton'
import { DotsThreeIcon, EqualsIcon, NoteIcon, PlusIcon, TimerIcon, TrendDownIcon, TrendUpIcon, WrenchIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { Weight } from '@/ui/Weight'
import { useUnitLabel, useUnits } from '@/ui/units'
import { useWorkout } from '../context'
import { matchPrevious, resolveGhosts, sessionPRs, setNumbers } from '../logic'
import { deloadFloorOf, suggestionBaseLoad, suggestionIncrementKg } from '../suggest'
import { workoutStrings } from '../strings'
import { tpl } from '../tpl'
import { GRID, SetRow, WIDE_ONLY } from './SetRow'

export interface ExerciseBlockProps {
  se: SessionExercise
  ex: ExerciseDef
  sets: WorkoutSet[]
  prefs: ExercisePrefs | undefined
  /** Position inside a superset (1-based), shown as a small index chip. */
  supersetIndex?: number
  /**
   * The program slot's target weight (kg; added load for bodyweight), when this exercise
   * still is the slot's exercise. The starting weight while the exercise has no history.
   */
  targetKg?: number | null
}

export function ExerciseBlock({ se, ex, sets, prefs, supersetIndex, targetKg = null }: ExerciseBlockProps) {
  const t = useStrings(workoutStrings)
  const c = useStrings(common)
  const L = useL()
  const unit = useUnitLabel()
  const units = useUnits()
  const { barKg } = useSettings()
  const { sessionId, rtl, actions } = useWorkout()
  const name = L.text(ex.name)
  const logType = ex.logType

  const recent = useRecentExerciseSessions(se.exerciseId, sessionId, 3)
  // The lifter's own step, else the exercise default unless last time's loads are off its grid
  // (12.5 kg dumbbells with a default of 2 step by 2.5). The Train tab's preview uses the same.
  const incrementKg = useMemo(
    () => suggestionIncrementKg(prefs?.incrementKg, ex.incrementKg, recent?.[0]?.sets, units),
    [prefs?.incrementKg, recent, ex.incrementKg, units],
  )
  // The keypad's ± step also follows the weights ticked today (after a first 12.5 kg dumbbell set,
  // the next sets step by 2.5, not the default 2). Only ticked sets: a weight being typed or
  // stepped is half-done and must not move the step under the lifter's thumb. Suggestions keep
  // the history-based step above.
  const todayLoads = sets
    .filter((x) => x.done && x.weightKg != null)
    .map((x) => x.weightKg!)
    .join(',')
  const stepKg = useMemo(() => {
    if (prefs?.incrementKg != null || !todayLoads) return incrementKg
    return inferIncrementKg(incrementKg, todayLoads.split(',').map(Number), units)
  }, [prefs?.incrementKg, todayLoads, incrementKg, units])
  const history = useExerciseSets(se.exerciseId)
  const prior = useMemo(() => (history ?? []).filter((s) => s.sessionId !== sessionId), [history, sessionId])
  const traits = useMemo(() => traitsOf(ex), [ex])

  // Barbell deloads stop at the empty bar (an EZ or Smith bar is not the Olympic bar of the settings).
  const bar = ex.equipment === 'barbell' ? barKg : undefined
  const deloadFloor = deloadFloorOf(ex)
  const suggestion = useMemo<Suggestion | null>(() => {
    if (!recent || logType === 'duration') return null
    return suggestNext(recent, se.repMin, se.repMax, incrementKg, { units, barKg: bar, deloadFloor })
  }, [recent, logType, se.repMin, se.repMax, incrementKg, units, bar, deloadFloor])

  const lastSets = recent?.[0]?.sets
  const previous = useMemo(() => matchPrevious(sets, lastSets), [sets, lastSets])
  // The target only seeds the ghosts once history has loaded (no flash of target → suggestion).
  const target = recent && logType !== 'duration' ? targetKg : null
  const ghosts = useMemo(
    () =>
      resolveGhosts({ sets, previous, suggestion, logType, repMin: se.repMin, repMax: se.repMax, incrementKg, units, targetKg: target }),
    [sets, previous, suggestion, logType, se.repMin, se.repMax, incrementKg, units, target],
  )
  const numbers = useMemo(() => setNumbers(sets), [sets])
  const prs = useMemo(() => sessionPRs(sets, prior, traits), [sets, prior, traits])

  useLayoutEffect(() => {
    actions.register({ se, ex, name, incrementKg: stepKg, traits, ghosts, previous, numbers, prior, suggestion, prs, ready: recent !== undefined })
  })

  const working = sets.filter((s) => s.kind !== 'warmup').length
  const setup = (prefs?.setup ?? []).filter((s) => s.value.trim())
  const note = prefs?.note?.trim()
  const muscle = ex.primary[0] ? c.muscles[ex.primary[0]] : null

  return (
    <section aria-label={name} data-se-id={se.id} className="@container flex flex-col">
      <div className="flex items-start gap-1 ps-4 pe-2">
        {supersetIndex != null && (
          <span aria-hidden className="mt-1.5 me-1 inline-grid size-6 shrink-0 place-items-center rounded-sm bg-tonal text-caption font-bold text-ink">
            <Num value={supersetIndex} />
          </span>
        )}
        <button
          type="button"
          onClick={() => actions.openTechnique(se.exerciseId)}
          aria-label={t.openTechnique(name)}
          className="press min-h-11 min-w-0 flex-1 py-1 text-start text-title text-ink [overflow-wrap:anywhere]"
        >
          {name}
        </button>
        <IconButton label={t.more(name)} icon={<DotsThreeIcon weight="bold" />} onClick={() => actions.openMenu(se.id)} />
      </div>

      <div className="flex items-center gap-3 px-4">
        <p className="min-w-0 flex-1 text-caption text-ink-2">
          {working === 0 ? (
            // No working sets (all deleted): the target range alone, never a plan of "0 ×".
            <bdi dir={rtl ? 'rtl' : 'ltr'} className="whitespace-nowrap font-semibold text-ink">
              {logType === 'duration' ? (
                <Num value={`${se.repMin}–${se.repMax}`} unit={c.sec} />
              ) : (
                <>
                  <Num value={`${se.repMin}–${se.repMax}`} /> {t.reps}
                </>
              )}
            </bdi>
          ) : logType === 'duration' ? (
            // Sets × seconds: the unit belongs to the range, so each part is its own island.
            <bdi dir={rtl ? 'rtl' : 'ltr'} className="whitespace-nowrap font-semibold text-ink">
              <Num value={working} /> × <Num value={`${se.repMin}–${se.repMax}`} unit={c.sec} />
            </bdi>
          ) : (
            <Num value={`${working} × ${se.repMin}–${se.repMax}`} className="font-semibold text-ink" />
          )}
          {muscle && <> · {muscle}</>}
          {' · '}
          {c.equipment[ex.equipment]}
          {ex.perHand && (
            <>
              {' · '}
              <span className="font-semibold text-ink">{t.perHand}</span>
            </>
          )}
        </p>
        <button
          type="button"
          onClick={() => actions.openRest(se.id)}
          aria-label={t.restChip(se.restSec > 0 ? clock(se.restSec) : t.restOff)}
          className="press inline-flex h-11 shrink-0 items-center gap-1.5 rounded-full bg-tonal px-3 text-label text-ink"
        >
          <TimerIcon size={18} aria-hidden />
          {se.restSec > 0 ? <Duration seconds={se.restSec} /> : <span>{t.restOff}</span>}
        </button>
      </div>

      {(setup.length > 0 || note) && (
        <button
          type="button"
          onClick={() => actions.openSetup(se.exerciseId)}
          aria-label={t.menuNoteSetup}
          className="press mx-2 mt-1 flex flex-col gap-0.5 rounded-md px-2 py-1.5 text-start active:bg-press"
        >
          {setup.length > 0 && (
            <span className="flex min-w-0 items-center gap-2 text-body text-ink-2">
              <WrenchIcon size={18} aria-hidden className="shrink-0 text-ink-3" />
              <span className="min-w-0 truncate">
                {setup.map((s, i) => (
                  <span key={i}>
                    {i > 0 && ' · '}
                    {s.label} <bdi className="font-semibold text-ink">{s.value}</bdi>
                  </span>
                ))}
              </span>
            </span>
          )}
          {note && (
            <span className="flex min-w-0 items-start gap-2 text-caption text-ink-2">
              <NoteIcon size={18} aria-hidden className="mt-px shrink-0 text-ink-3" />
              <span className="line-clamp-2 min-w-0 whitespace-pre-line">{note}</span>
            </span>
          )}
        </button>
      )}

      <Hint
        suggestion={suggestion}
        recentLoad={suggestionBaseLoad(recent)}
        se={se}
        logType={logType}
        targetKg={target}
      />

      {sets.length > 0 && (
        <div className={cn(GRID, 'mt-2 items-end px-4 pb-1 text-caption text-ink-3 *:min-w-0 *:truncate')} aria-hidden>
          <span className="text-center">{t.colSet}</span>
          <span className={cn('text-center', WIDE_ONLY)}>{t.colPrevious}</span>
          <span className="flex flex-col items-center">
            {logType === 'duration' ? (
              t.colTime
            ) : (
              <>
                {/* Per-hand and added loads get a small second line ("ק״ג / לכל יד"), never "ק״ג ליד" or "+ק״ג". */}
                <span className="max-w-full truncate leading-4">{unit}</span>
                {(ex.perHand || logType === 'bodyweight_reps') && (
                  // Wraps at large text instead of being cut ("per / hand").
                  <span className="max-w-full whitespace-normal text-center leading-4">
                    {ex.perHand ? t.colSubPerHand : t.colSubAdded}
                  </span>
                )}
              </>
            )}
          </span>
          <span className="text-center">{logType === 'duration' ? '' : t.colReps}</span>
          <span />
        </div>
      )}

      <div role="list" className="flex flex-col gap-1">
        {sets.map((s) => (
          <div role="listitem" key={s.id}>
            <SetRow
              set={s}
              ghost={ghosts.get(s.id)}
              previous={previous.get(s.id)}
              number={numbers.get(s.id) ?? s.index + 1}
              logType={logType}
              perHand={ex.perHand}
              prKinds={prs.get(s.id)}
            />
          </div>
        ))}
      </div>

      <div className="px-2 pt-1">
        <Button variant="ghost" icon={<PlusIcon weight="bold" />} onClick={() => actions.addSet(se.id)}>
          {t.addSet}
        </Button>
      </div>
    </section>
  )
}

const clock = (s: number) => `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`

function Hint({
  suggestion,
  recentLoad,
  se,
  logType,
  targetKg,
}: {
  suggestion: Suggestion | null
  recentLoad: number | null
  se: SessionExercise
  logType: ExerciseDef['logType']
  targetKg: number | null
}) {
  const t = useStrings(workoutStrings)
  const range = <Num value={`${se.repMin}–${se.repMax}`} />
  const top = <Num value={se.repMax} />
  let icon = TrendUpIcon
  let label: React.ReactNode = null
  let reason: React.ReactNode = null

  if (logType === 'duration') {
    return null
  }
  if (!suggestion) return <div className="h-2" aria-hidden />
  switch (suggestion.kind) {
    case 'new':
      return (
        <p className="mt-1 px-4 text-caption text-ink-2">
          {targetKg != null
            ? tpl(t.hintTarget, {
                weight: (
                  <Weight kg={targetKg} sign={logType === 'bodyweight_reps'} className="font-semibold text-ink" />
                ),
                range,
              })
            : tpl(logType === 'bodyweight_reps' ? t.hintNewBodyweight : t.hintNew, { range })}
        </p>
      )
    case 'weight': {
      const delta = suggestion.weightKg != null && recentLoad != null ? suggestion.weightKg - recentLoad : null
      label = delta != null ? <Weight kg={delta} sign /> : <Weight kg={suggestion.weightKg} />
      reason = tpl(t.hintWeight, { top: <Num value={se.repMax} /> })
      break
    }
    case 'reps': {
      label = <Num value={1} sign unit={t.repUnit(1)} />
      reason =
        suggestion.reason === 'increment-too-big'
          ? t.hintRepsBig
          : tpl(suggestion.mixed ? t.hintRepsMixed : t.hintReps, { top })
      break
    }
    case 'hold':
      icon = EqualsIcon
      label = suggestion.reason === 'top' ? t.hintSame : t.hintHold
      reason =
        suggestion.reason === 'break'
          ? tpl(t.hintHoldBreak, { days: <Num value={suggestion.gapDays ?? 0} /> })
          : suggestion.reason === 'top'
            ? tpl(t.hintTopMixed, { top })
            : tpl(t.hintHoldMiss, { min: <Num value={se.repMin} /> })
      break
    case 'deload': {
      // A break with nothing lighter to load (mixed loads, the empty bar, a stack's first plate,
      // bodyweight) eases back in through the reps only: it is not a weight drop.
      const repsOnly = suggestion.mixed || suggestion.sameLoad
      icon = TrendDownIcon
      label = repsOnly ? t.hintEaseBack : t.hintDeload
      const days = <Num value={suggestion.gapDays ?? 0} />
      // Bodyweight work: added load reads "+5 kg", and a drop to no added load reads as bodyweight.
      const bw = logType === 'bodyweight_reps'
      const toBodyweight = bw && suggestion.weightKg === 0
      const weight = <Weight kg={suggestion.weightKg} sign={bw} />
      reason =
        suggestion.reason !== 'break'
          ? tpl(toBodyweight ? t.hintDeloadMissBw : t.hintDeloadMiss, { min: <Num value={se.repMin} />, weight })
          : suggestion.mixed
            ? tpl(t.hintDeloadBreakMixed, { days, min: <Num value={se.repMin} /> })
            : suggestion.sameLoad
              ? tpl(t.hintDeloadBreakSame, { days, min: <Num value={se.repMin} /> })
              : tpl(toBodyweight ? t.hintDeloadBreakBw : t.hintDeloadBreak, { days, weight })
      break
    }
  }
  const Icon = icon
  return (
    <p className="mt-1 flex items-start gap-2 px-4 text-caption text-ink-2">
      <Icon size={16} weight="bold" aria-hidden className="mt-0.5 shrink-0 text-ink" />
      <span className="min-w-0">
        <span className="text-label text-ink">{label}</span>
        <span aria-hidden> · </span>
        {reason}
      </span>
    </p>
  )
}
