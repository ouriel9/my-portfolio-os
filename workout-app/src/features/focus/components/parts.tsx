/**
 * Small building blocks of the v3 focus screen (V3-WORKOUT-UX §3.1–3.4): the viewport, the
 * exercise block, the per-set progress ticks, the set dots, the state label, the time bar and the
 * rest pills. Every zone keeps its place in every state, so the thumb learns one layout.
 */
import { useEffect, useState, type ReactNode } from 'react'
import { useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { ExerciseLoop } from '@/demo3d/still/ExerciseLoop'
import { exerciseLoop } from '@/demo3d/still/exerciseLoops'
import { HourglassMediumIcon, PersonSimpleTaiChiIcon, PlayIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { tpl } from '@/features/workout/tpl'
import type { FocusPlan, FocusState, PlanSet } from '../machine'
import { focusStrings } from '../strings'

/* ───────────────────────── Viewport ───────────────────────── */

/** Under this width the top bar drops the workout letter and the exercise block is one line (§3.1). */
export const NARROW_PX = 400

export function useViewport(): { w: number; h: number } {
  const read = () => (typeof window === 'undefined' ? { w: 412, h: 915 } : { w: window.innerWidth, h: window.innerHeight })
  const [v, setV] = useState(read)
  useEffect(() => {
    const on = () => setV((p) => {
      const n = read()
      return n.w === p.w && n.h === p.h ? p : n
    })
    window.addEventListener('resize', on)
    return () => window.removeEventListener('resize', on)
  }, [])
  return v
}

/* ───────────────────────── Progress ticks ───────────────────────── */

/** One tick per set of the workout (skipped sets drop out), filled when logged, in reading order. 4 px. */
export function ProgressTicks({ plan, state, label }: { plan: FocusPlan; state: FocusState; label: string }) {
  const ticks: { id: string; done: boolean; current: boolean }[] = []
  for (const ex of plan.exercises)
    for (const s of ex.sets) {
      const st = state.status[s.setId]
      if (st === 'skipped') continue
      ticks.push({ id: s.setId, done: st === 'done', current: s.setId === state.cursor.setId && state.cursor.phase !== 'done' })
    }
  const done = ticks.filter((x) => x.done).length
  return (
    <div role="progressbar" aria-label={label} aria-valuemin={0} aria-valuemax={ticks.length} aria-valuenow={done} className="flex h-1 shrink-0 gap-[2px] px-4">
      {ticks.map((x) => (
        <span key={x.id} className={cn('h-full min-w-0 flex-1 rounded-full transition-colors duration-moderate', x.done ? 'bg-ink' : x.current ? 'bg-ink/40' : 'bg-ink/15')} />
      ))}
    </div>
  )
}

/* ───────────────────────── Set dots ●●◐○ ───────────────────────── */

export function SetDots({ plan, state, set }: { plan: FocusPlan; state: FocusState; set: PlanSet }) {
  const sets = plan.exercises[set.exerciseIndex]?.sets.filter((s) => (s.kind === 'warmup') === (set.kind === 'warmup')) ?? []
  return (
    <span aria-hidden className="flex shrink-0 items-center gap-1.5">
      {sets.map((s) => {
        const st = state.status[s.setId]
        const current = s.setId === set.setId
        return (
          <span
            key={s.setId}
            data-dot={st ?? (current ? 'current' : 'open')}
            className={cn(
              'relative size-2.5 shrink-0 overflow-hidden rounded-full transition-colors duration-moderate',
              st === 'done' && 'bg-ink',
              st === 'skipped' && 'border border-ink-3',
              !st && !current && 'bg-ink/25',
              !st && current && 'ring-2 ring-ink ring-inset',
            )}
          >
            {/* ◐: the current set is half filled (start side). */}
            {!st && current && <span className="absolute inset-y-0 start-0 w-1/2 bg-ink" />}
          </span>
        )
      })}
    </span>
  )
}

/* ───────────────────────── Exercise block ───────────────────────── */

/**
 * 412: the name (24 px, at most 2 lines) over "סט 3 מתוך 4 ●●◐○" (18 px), with the "סט אחרון" pill
 * on the last set in GO. Narrow (360): the name at 19 px on up to two lines (never cut after one
 * line), the set kept beside it.
 * `lead` (the exercise loop, §3.13) sits at the start side, centred on the block: narrow, the block
 * is then two lines (the name over the set) so the loop does not take the name's width; beside the big
 * loop (`leadBig`) the name may take two lines.
 */
export function ExerciseBlock({
  name,
  set,
  plan,
  state,
  narrow,
  lastSetPill,
  lead,
  leadBig = false,
}: {
  name: string
  set: PlanSet
  plan: FocusPlan
  state: FocusState
  narrow: boolean
  lastSetPill: boolean
  lead?: ReactNode
  /** The loop is the big one (GO · first set): narrow, the name may take two lines beside it. */
  leadBig?: boolean
}) {
  const t = useStrings(focusStrings)
  const setText = tpl(set.kind === 'warmup' ? t.warmupOf : t.setOf, { n: <Num value={set.number} />, m: <Num value={set.of} /> })
  const pill = lastSetPill && (
    <span className="shrink-0 rounded-full border border-ink/40 px-2.5 py-0.5 text-[15px] leading-tight font-semibold text-ink">{t.lastSet}</span>
  )
  if (lead && narrow)
    return (
      <div data-exercise-block="" data-with-loop="" className="flex min-h-12 shrink-0 items-center gap-2.5">
        {lead}
        <div className="flex min-w-0 flex-1 flex-col">
          <h1 className={cn('line-clamp-2 font-semibold text-ink [overflow-wrap:anywhere]', leadBig ? 'text-[22px] leading-tight' : 'text-[19px] leading-[1.2]')}>{name}</h1>
          <div className="flex min-w-0 items-center gap-2">
            <span className="shrink-0 text-[18px] leading-tight text-ink-2">{setText}</span>
            {pill}
          </div>
        </div>
      </div>
    )
  if (lead)
    return (
      <div data-exercise-block="" data-with-loop="" className="flex shrink-0 items-center gap-3">
        {lead}
        <div className="flex min-w-0 flex-1 flex-col gap-1">
          <h1 className="line-clamp-2 text-[24px] leading-[1.2] font-semibold text-ink [overflow-wrap:anywhere]">{name}</h1>
          <div className="flex min-h-6 flex-wrap items-center gap-x-3 gap-y-1">
            <span className="text-[18px] leading-tight text-ink-2">{setText}</span>
            <SetDots plan={plan} state={state} set={set} />
            {pill}
          </div>
        </div>
      </div>
    )
  if (narrow)
    return (
      // The set sits at the row's far end: a name on two lines never leaves a "·" hanging between them.
      <div data-exercise-block="" className="flex min-h-[46px] shrink-0 items-center gap-3">
        <h1 className="line-clamp-2 min-w-0 text-[19px] leading-[1.2] font-semibold text-ink [overflow-wrap:anywhere]">{name}</h1>
        <span className="ms-auto shrink-0 text-[18px] leading-tight text-ink-2">{setText}</span>
        {pill}
      </div>
    )
  return (
    <div data-exercise-block="" className="flex shrink-0 flex-col gap-1">
      <h1 className="line-clamp-2 text-[24px] leading-[1.2] font-semibold text-ink [overflow-wrap:anywhere]">{name}</h1>
      <div className="flex min-h-6 flex-wrap items-center gap-x-3 gap-y-1">
        <span className="text-[18px] leading-tight text-ink-2">{setText}</span>
        <SetDots plan={plan} state={state} set={set} />
        {pill}
      </div>
    </div>
  )
}

/* ───────────────────────── State label ───────────────────────── */

export type LabelTone = 'rest' | 'last10' | 'go' | 'hold' | 'set'

/**
 * "מנוחה" / "עוד רגע" / "▶ עכשיו" (green pill) / "החזקה" / "בסט" (3.0.1: a set under way, a green-edged
 * pill with a green dot); `extra` follows it (superset / drop set).
 */
export function StateLabel({ tone, extra }: { tone: LabelTone; extra?: ReactNode }) {
  const t = useStrings(focusStrings)
  return (
    <div data-state-label={tone} className="flex min-h-[22px] shrink-0 flex-wrap items-center gap-x-2 gap-y-1">
      {tone === 'go' ? (
        <span className="inline-flex items-center gap-1.5 rounded-full bg-go px-3 py-0.5 text-[16px] leading-tight font-bold text-go-ink">
          <PlayIcon aria-hidden size={14} weight="fill" />
          {t.stateGo}
        </span>
      ) : tone === 'set' ? (
        <span className="inline-flex items-center gap-2 rounded-full border-2 border-go px-3 py-0.5 text-[16px] leading-tight font-bold text-ink">
          <span aria-hidden className="size-2.5 shrink-0 rounded-full bg-go" />
          {t.stateInSet}
        </span>
      ) : tone === 'last10' ? (
        <span className="inline-flex items-center gap-1.5 text-[16px] leading-tight font-semibold text-rest light:rounded-full light:bg-rest light:px-3 light:py-0.5 light:text-on-rest">
          <HourglassMediumIcon aria-hidden size={16} weight="bold" />
          {t.stateLast10}
        </span>
      ) : (
        <span
          className={cn(
            'text-[16px]',
            // REST is a sky pill, as GO is a green one; the line box stays 22 px, the row's height.
            tone === 'hold' ? 'leading-tight font-medium text-ink-2' : 'rounded-full bg-rest px-3 leading-[22px] font-semibold text-on-rest',
          )}
        >
          {tone === 'hold' ? t.stateHold : t.stateRest}
        </span>
      )}
      {extra && <span className="text-[16px] leading-tight font-medium text-ink-2">{extra}</span>}
    </div>
  )
}

/* ───────────────────────── Demo button ───────────────────────── */

/**
 * "הדגמה" (3.0.1): opens the exercise's 3D demo in a sheet. A secondary pill at the end of the
 * state-label row, laid out as tall as the label (a 34 px pill with a −6 px margin), so the §3.1
 * shrink ladder and every number keep their place. The pill stays inside the row's 8 px gaps, clear of
 * the station card and the hero; its touch area (the ::before, −6 px from inside the 1 px border) reaches
 * 5 px further up and down, so the target is 44 px. It is stacked above the blocks that follow it (`relative z-[1]`): on a short screen
 * the centred hero's text box spills up over the row (REST at 360 × 640: by 34 px) and would otherwise
 * take those taps.
 */
export function DemoButton({ name, onOpen }: { name: string; onOpen: () => void }) {
  const t = useStrings(focusStrings)
  return (
    <button
      type="button"
      data-demo-button=""
      aria-label={t.demoA11y(name)}
      onClick={() => {
        select()
        onOpen()
      }}
      className="press relative z-[1] -my-[6px] ms-auto inline-flex h-[34px] shrink-0 items-center gap-1.5 rounded-full border border-line bg-raised px-3.5 text-[16px] leading-none font-semibold text-ink before:absolute before:inset-x-0 before:-inset-y-[6px] before:content-[''] active:bg-press light:bg-surface"
    >
      <PersonSimpleTaiChiIcon aria-hidden size={20} weight="bold" />
      {t.demo}
    </button>
  )
}

/* ───────────────────────── Exercise loop ───────────────────────── */

/**
 * The exercise's loop as a button that opens the demo sheet (§3.13): the same sheet as "הדגמה", so
 * tapping the picture is a look, not a step. The touch area is at least 44 px (the small loop is 48);
 * it is stacked above the blocks that follow it, as the Demo button is (the hero's text box can spill
 * up over a short screen). Renders nothing for an exercise without a loop (no empty box).
 */
export function LoopButton({ clipId, name, size, role, onOpen }: { clipId: string | null | undefined; name: string; size: number; role: 'inline' | 'go-intro' | 'rest-next'; onOpen: () => void }) {
  if (!exerciseLoop(clipId)) return null
  const box = Math.max(44, size)
  return (
    <button
      type="button"
      data-loop-button={role}
      data-loop-size={size}
      onClick={() => {
        select()
        onOpen()
      }}
      style={{ width: box, height: box }}
      className="press relative z-[1] grid shrink-0 place-items-center rounded-xl outline-offset-2 active:opacity-80"
    >
      <ExerciseLoop clipId={clipId} name={name} size={size} />
    </button>
  )
}

/* ───────────────────────── Time bar ───────────────────────── */

/**
 * REST and WORKING (8 px): the share of the time gone, filling from the left in both languages
 * (time is never mirrored, design-principles D5) and reaching the end at GO. REST is sky blue;
 * REST · last 10 in light mode is 12 px; a hold is ink-2. In the last 10 s it pulses once a second
 * when motion is allowed.
 */
export function TimeBar({ fill, tone }: { fill: number; tone: 'rest' | 'last10' | 'hold' }) {
  return (
    <div
      dir="ltr"
      aria-hidden
      data-time-bar={tone}
      className={cn('relative w-full shrink-0 overflow-hidden rounded-full bg-ink/15', tone === 'last10' ? 'h-2 light:h-3' : 'h-2')}
    >
      <div
        className={cn(
          'absolute inset-y-0 left-0 rounded-full transition-[width] duration-1000 ease-linear motion-reduce:transition-none',
          tone === 'hold' ? 'bg-ink-2' : 'bg-rest',
          tone === 'last10' && 'motion-safe:animate-[focus-pulse_1s_ease-in-out_infinite]',
        )}
        style={{ width: `${Math.round(Math.min(1, Math.max(0, fill)) * 1000) / 10}%` }}
      />
    </div>
  )
}

/* ───────────────────────── Rest pills ───────────────────────── */

/**
 * `[פחות 15 שנ׳] [עוד 30 שנ׳]` (52 / 48 px, at least 16 px apart). Laid out like a number line in
 * both languages: less on the left, more on the right. GO · late shows `more` only.
 */
export function RestPills({ onLess, onMore, narrow, moreOnly }: { onLess?: () => void; onMore: () => void; narrow: boolean; moreOnly?: boolean }) {
  const t = useStrings(focusStrings)
  const pill = cn(
    'press inline-flex min-w-[132px] items-center justify-center rounded-full border border-line bg-raised px-5 text-[18px] font-semibold text-ink active:bg-press light:bg-surface',
    narrow ? 'h-12' : 'h-[52px]',
  )
  const tap = (f: () => void) => () => {
    select()
    f()
  }
  return (
    <div dir="ltr" data-rest-pills="" className={cn('flex w-full shrink-0 items-center gap-4', moreOnly ? 'justify-center' : 'justify-between')}>
      {!moreOnly && onLess && (
        <button type="button" className={pill} aria-label={t.restLessA11y} onClick={tap(onLess)}>
          <span dir="auto">{t.restLess}</span>
        </button>
      )}
      <button type="button" className={pill} aria-label={t.restMoreA11y} onClick={tap(onMore)}>
        <span dir="auto">{t.restMore}</span>
      </button>
    </div>
  )
}

/* ───────────────────────── Live region ───────────────────────── */

/** One polite announcement per state change (§3.12); never the countdown itself. */
export function LiveRegion({ text }: { text: string }) {
  return (
    <p aria-live="polite" aria-atomic="true" className="sr-only" data-focus-live="">
      {text}
    </p>
  )
}
