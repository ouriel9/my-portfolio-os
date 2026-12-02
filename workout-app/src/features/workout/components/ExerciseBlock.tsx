/**
 * One exercise of the active session: name (→ technique), target, rest chip, ⋯,
 * sticky note + machine setup, progression hint, the set grid and "Add set".
 * Owns the exercise's live queries (last sessions, full history) and registers
 * the derived data (ghosts, previous, PRs) with the page for event handlers.
 */
import { useLayoutEffect, useMemo } from 'react'
import { useExerciseSets, useRecentExerciseSessions } from '@/app/hooks'
import { suggestNext, workingLoad, type Suggestion } from '@/core/progression'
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
  const { sessionId, rtl, actions } = useWorkout()
  const name = L.text(ex.name)
  const incrementKg = prefs?.incrementKg ?? ex.incrementKg
  const logType = ex.logType

  const recent = useRecentExerciseSessions(se.exerciseId, sessionId, 3)
  const history = useExerciseSets(se.exerciseId)
  const prior = useMemo(() => (history ?? []).filter((s) => s.sessionId !== sessionId), [history, sessionId])
  const traits = useMemo(() => traitsOf(ex), [ex])

  const suggestion = useMemo<Suggestion | null>(() => {
    if (!recent || logType === 'duration') return null
    return suggestNext(recent, se.repMin, se.repMax, incrementKg, { units })
  }, [recent, logType, se.repMin, se.repMax, incrementKg, units])

  const lastSets = recent?.[0]?.sets
  const previous = useMemo(() => matchPrevious(sets, lastSets), [sets, lastSets])
  // The target only seeds the ghosts once history has loaded (no flash of target → suggestion).
  const target = recent && logType !== 'duration' ? targetKg : null
  const ghosts = useMemo(
    () => resolveGhosts({ sets, previous, suggestion, logType, repMin: se.repMin, incrementKg, units, targetKg: target }),
    [sets, previous, suggestion, logType, se.repMin, incrementKg, units, target],
  )
  const numbers = useMemo(() => setNumbers(sets), [sets])
  const prs = useMemo(() => sessionPRs(sets, prior, traits), [sets, prior, traits])

  useLayoutEffect(() => {
    actions.register({ se, ex, name, incrementKg, traits, ghosts, previous, numbers, prior, suggestion, prs, ready: recent !== undefined })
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
          className="press min-h-11 min-w-0 flex-1 py-1 text-start text-title text-ink"
        >
          {name}
        </button>
        <IconButton label={t.more(name)} icon={<DotsThreeIcon weight="bold" />} onClick={() => actions.openMenu(se.id)} />
      </div>

      <div className="flex items-center gap-3 px-4">
        <p className="min-w-0 flex-1 text-caption text-ink-2">
          {logType === 'duration' ? (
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
        recentLoad={lastSets ? workingLoad(lastSets) : null}
        se={se}
        logType={logType}
        targetKg={target}
      />

      <div className={cn(GRID, 'mt-2 px-4 pb-1 text-caption text-ink-3 *:min-w-0 *:truncate')} aria-hidden>
        <span className="text-center">{t.colSet}</span>
        <span className={cn('text-center', WIDE_ONLY)}>{t.colPrevious}</span>
        <span className="text-center">
          {logType === 'duration'
            ? t.colTime
            : logType === 'bodyweight_reps'
              ? `+${unit}`
              : ex.perHand
                ? t.colPerHand(unit)
                : unit}
        </span>
        <span className="text-center">{logType === 'duration' ? '' : t.colReps}</span>
        <span />
      </div>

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
            : tpl(t.hintNew, { range })}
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
      reason = suggestion.reason === 'increment-too-big' ? t.hintRepsBig : t.hintReps
      break
    }
    case 'hold':
      icon = EqualsIcon
      label = t.hintHold
      reason =
        suggestion.reason === 'break'
          ? tpl(t.hintHoldBreak, { days: <Num value={suggestion.gapDays ?? 0} /> })
          : tpl(t.hintHoldMiss, { min: <Num value={se.repMin} /> })
      break
    case 'deload':
      icon = TrendDownIcon
      label = t.hintDeload
      reason =
        suggestion.reason === 'break'
          ? tpl(t.hintDeloadBreak, { days: <Num value={suggestion.gapDays ?? 0} />, weight: <Weight kg={suggestion.weightKg} /> })
          : tpl(t.hintDeloadMiss, { min: <Num value={se.repMin} />, weight: <Weight kg={suggestion.weightKg} /> })
      break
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
