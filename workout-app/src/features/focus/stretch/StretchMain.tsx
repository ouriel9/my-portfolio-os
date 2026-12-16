/**
 * The guided stretching screen (V3-SPEC §9.4–9.7, §10.4 rows 35–40): an owner on the floor, a
 * strap in one hand, reads the item, the side and the time left from arm's length and never has to
 * touch the phone; when they do, the buttons are big.
 *
 *   top bar 48       "Mobility · 12:04 · 3/8" · ⌄
 *   ticks 4          one per hold
 *   item             name (24 px) · [ימין] · "סט 1 מתוך 2" (per side; PNF: "מחזור 1 מתוך 3")
 *   state label      החזקה / התכוננות / החלפת צד / בהשהיה
 *   visual zone      get-ready: the still (or a clean text card), the first cue, the equipment ·
 *                    hold: a smaller still and the rotating cue (PNF: the push, then relax) ·
 *                    switch: words only
 *   clock            the countdown (+10 שנ׳ beside it in a hold), tabular, LTR
 *   drain bar 8
 *   sub-line         "הבא: שמאל" / "הבא: {item}" / "החזקה אחרונה" · "חלק 2 מתוך 3"
 *   big buttons 88   Pause / Resume · Skip (a hold) · Start now (a countdown)
 *   utility row 56   ↶ ביטול · הסבר · ⋯ עוד
 *
 * Nothing scrolls: the visual zone takes what is left and the still is sized to it.
 */
import { useEffect, useLayoutEffect, useReducer, useRef, useState, type ReactNode, type RefObject } from 'react'
import { useLatestBodyweight } from '@/app/hooks'
import { goBack } from '@/app/navigation'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { setSessionEffort } from '@/core/effort'
import { FALLBACK_KG } from '@/core/heartRate'
import type { Session } from '@/core/types'
import { getStretchItem } from '@/data/stretches'
import { StretchStill } from '@/demo3d/still/StretchStill'
import { stretchStill } from '@/demo3d/still/stretchStills'
import { tpl, tplText } from '@/features/workout/tpl'
import { colonOf, useL, useStrings } from '@/i18n'
import { tap as tapHaptic } from '@/native/haptics'
import { cn } from '@/ui/cn'
import { Duration, formatClock } from '@/ui/Duration'
import { ArrowCounterClockwiseIcon, CaretDownIcon, DirIcon, DotsThreeIcon, InfoIcon, PauseIcon, PlayIcon, SkipForwardIcon, StopIcon } from '@/ui/icons'
import { IconButton } from '@/ui/IconButton'
import { Num } from '@/ui/Num'
import { useTopBarInset } from '@/ui/useStickyActionInset'
import { ItemSheet } from '@/features/stretching/components/ItemSheet'
import { DoneGarmin } from '../components/DoneGarmin'
import { EffortSheet } from '../components/EffortSheet'
import { WatchStrip } from '../components/GarminChips'
import { LiveRegion, NARROW_PX, ProgressTicks, TimeBar, useViewport } from '../components/parts'
import { HOLD_MAX_SEC, progress, type FocusPlan, type FocusState } from '../machine'
import type { FocusController } from '../useFocusController'
import { useFocusLive } from '../useFocusLive'
import { doneHrFrom } from '../watchLive'
import { focusStrings } from '../strings'
import { stretchScreen, type Side, type StretchScreen } from './model'
import { ResumeSheet, StretchMenu } from './StretchSheets'
import { StretchDone } from './StretchDone'
import { stretchRunStrings } from './strings'
import { useSecondCues, useStretchRuntime } from './useStretchRuntime'

type T = (typeof stretchRunStrings)['en']

export function StretchMain({ session, c }: { session: Session; c: FocusController }) {
  const t = useStrings(stretchRunStrings)
  const ft = useStrings(focusStrings)
  const L = useL()
  const settings = useSettings()
  const bw = useLatestBodyweight() ?? null
  const plan = c.plan!
  const state = c.state!
  const { w, h } = useViewport()
  const narrow = w < NARROW_PX
  const now = useAlignedNow(clockAnchor(state, plan))
  const s = stretchScreen(plan, state, now)
  const live = useFocusLive(session, {
    now,
    kg: session.bodyweightKg ?? bw,
    restSet: null,
  })

  /* ── sheets ── */
  const [menu, setMenu] = useState(false)
  const [howTo, setHowTo] = useState<string | null>(null)
  const [effort, setEffort] = useState(false)
  const sheetOpen = menu || howTo != null || effort

  /* ── the runtime: get-ready, hide → pause → sheet, keep-awake, transition cues ── */
  const rt = useStretchRuntime(c, { sheetOpen })
  const vibrate = settings.restVibration
  useSecondCues(s, rt.active && !rt.resumeFrom, { sound: settings.restSound, vibration: vibrate }, settings.guidedTicks)
  const announce = useAnnouncement(s, t)

  const topRef = useRef<HTMLDivElement>(null)
  useTopBarInset(topRef)

  /* ── actions ── */
  const press = (fn: () => void) => () => {
    if (vibrate) tapHaptic()
    fn()
  }
  const pause = () => c.dispatch({ type: 'PAUSE' })
  const resume = () => c.dispatch({ type: 'RESUME' })
  /** LOG of the set on screen: ends a hold now (its time held is logged) or starts it now. */
  const advance = () => void c.log()
  const plus10 = () => {
    if (!s.set) return
    const target = Math.min(HOLD_MAX_SEC, (s.totalSec || s.set.target.durationSec || 0) + 10)
    c.dispatch({ type: 'SET_HOLD', setId: s.set.setId, holdSec: target })
  }
  const finishNow = () => {
    // Skips what is left, item by item, so DONE shows what was done and the back button can undo it.
    // Each dispatch runs on the controller's latest state; one past DONE changes nothing.
    const left = plan.exercises.filter((e) => e.sets.some((x) => !state.status[x.setId])).length
    for (let i = 0; i < left; i++) c.dispatch({ type: 'SKIP_EXERCISE' })
  }
  const backToSkipped = () => {
    let k = 0
    for (let i = state.history.length - 1; i >= 0 && state.history[i].logged.length === 0; i--) k++
    for (let i = 0; i < Math.max(1, k); i++) c.dispatch({ type: 'UNDO' })
  }
  const save = () => (settings.askSessionEffort ? setEffort(true) : c.dispatch({ type: 'FINISH' }))

  const p = progress(plan, state)
  const ex = s.exercise
  const item = ex ? getStretchItem(ex.exerciseId) : undefined
  const name = ex ? L.text(ex.name) : ''
  const done = s.kind === 'done'

  return (
    <div
      className="fixed inset-0 flex flex-col overflow-hidden bg-bg pb-safe"
      data-focus-state={s.kind === 'hold' ? 'hold' : s.kind === 'done' ? 'done' : 'rest'}
      data-stretch-state={s.kind}
      data-paused={s.paused || undefined}
      data-auto={s.auto || undefined}
      data-side={s.side ?? undefined}
    >
      <LiveRegion text={announce} />
      <div ref={topRef} className="shrink-0 pt-safe">
        <TopBar plan={plan} narrow={narrow} itemNo={done ? plan.exercises.length : s.itemNo} itemCount={s.itemCount} onMinimise={() => goBack(routes.train)} />
        <WatchStrip live={live} />
        <ProgressTicks plan={plan} state={state} label={`${t.progress}: ${p.setsDone}/${p.setsTotal}`} />
      </div>

      {done ? (
        <StretchDone
          session={session}
          plan={plan}
          state={state}
          sets={c.sets}
          now={now}
          garmin={<DoneGarmin hr={doneHrFrom(session.metrics, session.bodyweightKg ?? bw ?? FALLBACK_KG, ft.kcalSourceActive)} recording={live?.watch === 'recording'} />}
          onSave={save}
          onBack={backToSkipped}
        />
      ) : s.set && ex ? (
        <>
          <div data-focus-column="" className="flex min-h-0 flex-1 flex-col gap-2 overflow-hidden px-4 pt-3 pb-2">
            <ItemHeader name={name} side={s.side} round={s.round} narrow={narrow} t={t} />
            <StretchLabel s={s} t={t} />
            <VisualZone s={s} itemId={ex.exerciseId} name={name} t={t} w={w} h={h} />
            <Clock s={s} t={t} w={w} h={h} onPlus={press(plus10)} />
            <TimeBar fill={s.drain} tone={s.kind === 'hold' ? 'hold' : 'rest'} />
            <SubLine s={s} t={t} />
          </div>
          <Buttons s={s} t={t} onPause={press(pause)} onResume={press(resume)} onAdvance={press(advance)} />
        </>
      ) : (
        <div className="flex-1" />
      )}

      <nav data-utility-row="" aria-label={t.menuTitle} className="flex h-14 shrink-0 items-stretch gap-2 px-4">
        <UtilityCell testid="undo" onClick={press(c.undo)} disabled={!c.canUndo}>
          <DirIcon icon={ArrowCounterClockwiseIcon} aria-hidden size={24} weight="bold" />
          {t.undo}
        </UtilityCell>
        {!done && item && (
          <UtilityCell testid="how-to" onClick={() => setHowTo(item.id)}>
            <InfoIcon aria-hidden size={24} weight="bold" />
            {t.howTo}
          </UtilityCell>
        )}
        <UtilityCell testid="more" onClick={() => setMenu(true)}>
          <DotsThreeIcon aria-hidden size={24} weight="bold" />
          {t.more}
        </UtilityCell>
      </nav>

      {/* ── sheets ── */}
      <StretchMenu
        open={menu}
        onOpenChange={setMenu}
        canSkip={!done && !!s.set}
        watchLeads={rt.watchOpen}
        onSkipItem={() => c.dispatch({ type: 'SKIP_EXERCISE' })}
        onFinish={finishNow}
        onDiscard={() => void c.discard()}
      />
      <ItemSheet itemId={howTo} onClose={() => setHowTo(null)} />
      <ResumeSheet
        open={rt.resumeFrom != null && !done}
        item={name}
        side={s.side}
        pausedSec={rt.resumeFrom != null ? Math.max(0, (now - rt.resumeFrom) / 1000) : 0}
        onContinue={rt.resumeContinue}
        onJump={rt.resumeJump}
        onDismiss={rt.resumeDismiss}
      />
      <EffortSheet
        open={effort}
        onOpenChange={setEffort}
        onSave={async (v) => {
          if (v != null) await setSessionEffort(session.id, v)
          c.dispatch({ type: 'FINISH' })
        }}
      />
    </div>
  )
}

/* ───────────────────────── Top bar ───────────────────────── */

function TopBar({ plan, narrow, itemNo, itemCount, onMinimise }: { plan: FocusPlan; narrow: boolean; itemNo: number; itemCount: number; onMinimise: () => void }) {
  const t = useStrings(stretchRunStrings)
  const now = useAlignedNow(plan.startedAt)
  return (
    <header className="flex h-12 items-center gap-2 ps-4 pe-1">
      <p className="flex min-w-0 flex-1 items-center gap-1.5 text-[16px] leading-tight font-semibold text-ink">
        {!narrow && plan.title && (
          <>
            <bdi className="truncate">{plan.title}</bdi>
            <span aria-hidden className="text-ink-3">
              ·
            </span>
          </>
        )}
        <span role="timer" aria-live="off" aria-label={t.elapsed}>
          <Duration seconds={(now - plan.startedAt) / 1000} />
        </span>
        <span aria-hidden className="text-ink-3">
          ·
        </span>
        <span className="text-ink-2" aria-label={tplText(t.itemOf, { n: itemNo, m: itemCount })}>
          <Num value={`${itemNo}/${itemCount}`} />
        </span>
      </p>
      <IconButton label={t.minimise} icon={<CaretDownIcon weight="bold" />} onClick={onMinimise} className="size-12" />
    </header>
  )
}

/* ───────────────────────── Item, side, state ───────────────────────── */

function SideBadge({ side, t, big }: { side: Side; t: T; big?: boolean }) {
  return (
    <span
      data-side-badge={side}
      aria-label={tplText(t.sideA11y, { side: t.side[side] })}
      className={cn('inline-flex shrink-0 items-center rounded-full border-2 border-ink bg-raised px-3 font-bold text-ink light:bg-surface', big ? 'h-9 text-[20px]' : 'h-8 text-[18px]')}
    >
      {t.side[side]}
    </span>
  )
}

function ItemHeader({ name, side, round, narrow, t }: { name: string; side: Side | null; round: StretchScreen['round']; narrow: boolean; t: T }) {
  return (
    <div data-exercise-block="" className="flex shrink-0 flex-col gap-1.5">
      <h1 className={cn('line-clamp-2 leading-[1.2] font-semibold text-ink [overflow-wrap:anywhere]', narrow ? 'text-[22px]' : 'text-[24px]')}>{name}</h1>
      <div className="flex min-h-8 flex-wrap items-center gap-x-3 gap-y-1">
        {side && <SideBadge side={side} t={t} big={!narrow} />}
        {round && round.m > 1 && (
          <span data-round={round.pnf ? 'pnf' : 'set'} className="text-[18px] leading-tight text-ink-2">
            {tpl(round.pnf ? t.cycleOf : t.setOf, { n: <Num value={round.n} />, m: <Num value={round.m} /> })}
          </span>
        )}
      </div>
    </div>
  )
}

function StretchLabel({ s, t }: { s: StretchScreen; t: T }) {
  const text = s.paused ? t.statePaused : s.kind === 'hold' ? t.stateHold : s.kind === 'prep' ? t.stateGetReady : s.kind === 'switch' ? t.stateSwitch : s.kind === 'again' ? t.stateAgain : t.stateReady
  return (
    <div data-state-label={s.paused ? 'paused' : s.kind} className="flex min-h-[22px] shrink-0 items-center gap-2">
      {s.paused ? (
        <span className="inline-flex items-center gap-1.5 rounded-full bg-tonal px-3 py-0.5 text-[16px] leading-tight font-bold text-ink">
          <PauseIcon aria-hidden size={14} weight="fill" />
          {text}
        </span>
      ) : (
        <span className="text-[16px] leading-tight font-medium text-ink-2">{text}</span>
      )}
    </div>
  )
}

/* ───────────────────────── The visual zone ───────────────────────── */

const firstSentence = (text: string) => {
  const m = /^(.+?[.!?])\s/u.exec(text)
  return m ? m[1] : text
}

function VisualZone({ s, itemId, name, t, w, h }: { s: StretchScreen; itemId: string; name: string; t: T; w: number; h: number }) {
  const L = useL()
  const zone = useRef<HTMLDivElement>(null)
  const box = useBox(zone, `${w}x${h}|${s.kind}|${s.set?.setId}`)
  // The text under the still is measured (its width is the zone's, whatever the still), so the
  // still takes exactly the height left and the text is never cut.
  const text = useRef<HTMLDivElement>(null)
  const textBox = useBox(text, `${box.w}|${s.kind}|${s.set?.setId}|${s.cueIndex}|${s.pnf?.phase ?? ''}`)
  const item = getStretchItem(itemId)
  const cues = L.list(item?.content?.cues)
  const setup = L.list(item?.content?.setup)
  const equipment = item?.equipmentNote ? L.text(item.equipmentNote) : null
  const sideRef = item?.sideRef ? L.text(item.sideRef) : null
  const side = s.side
  const still = stretchStill(itemId, side)
  /** Frames side by side (a strip shares the width); 0 = text only. */
  const frames = !still ? 0 : still.visual === 'strip' ? still.frames.length : 1

  let body: ReactNode = null
  if (s.kind === 'switch') {
    // Row 37: words only.
    body = (
      <p data-switch-words="" className="text-center text-[30px] leading-tight font-bold text-ink">
        {side ? tpl(t.switchTitle, { side: t.side[side] }) : t.stateSwitch}
      </p>
    )
  } else if (s.kind === 'hold') {
    const pnf = s.pnf
    const pushCue = item?.hold?.pnf ? firstSentence(L.text(item.hold.pnf.cue)) : t.pnfPush
    const cue = cues.length ? cues[s.cueIndex % cues.length] : null
    const line = pnf ? (
      <span className="flex flex-col items-center gap-1" data-pnf={pnf.phase}>
        <span className="inline-flex items-center gap-2 rounded-full bg-tonal px-3 py-0.5 text-[16px] font-bold text-ink">
          {pnf.phase === 'push' ? t.pnfPush : t.pnfRelax}
          {pnf.phase === 'push' && <Num value={formatClock(pnf.leftSec)} />}
        </span>
        <span>{pnf.phase === 'push' ? pushCue : t.pnfRelaxCue}</span>
      </span>
    ) : cue ? (
      <span data-rotating-cue={s.cueIndex % cues.length}>{side ? `${t.side[side]}${colonOf(L.locale)}${cue}` : cue}</span>
    ) : null
    const size = stillSize(box, line ? textBox.h : 0, 240, frames)
    body = (
      <>
        {size > 0 && <StretchStill item={itemId} side={side ?? undefined} label={name} size={size} />}
        {line && (
          <div ref={text} className="max-w-full">
            <p className="line-clamp-3 text-center text-[18px] leading-snug text-ink-2">{line}</p>
          </div>
        )}
      </>
    )
  } else {
    // prep / again / ready: row 35, the still (or a clean text card), the first cue, the equipment.
    // The words under a still stay laid out (and measured) whether the still fits or not: when it
    // does not fit above them (a short phone), they stand alone and the cue is never cut. Mounting
    // them only beside the still made the measure flip between the two and leave the still on top
    // of a cut cue (360 × 640, the "again" countdown).
    const first = cues[0] ?? null
    const words =
      first || equipment ? (
        <div ref={text} className="flex max-w-full flex-col items-center gap-2">
          {first && <p className="line-clamp-3 text-center text-[18px] leading-snug text-ink-2">{side ? `${t.side[side]}${colonOf(L.locale)}${first}` : first}</p>}
          {equipment && <p className="text-center text-[16px] leading-tight text-ink-2">{tpl(t.needs, { what: equipment })}</p>}
        </div>
      ) : null
    const size = frames > 0 ? stillSize(box, words ? textBox.h : 0, 280, frames) : 0
    body =
      size > 0 || (frames > 0 && words) ? (
        <>
          {size > 0 && <StretchStill item={itemId} side={side ?? undefined} label={name} size={size} />}
          {words}
        </>
      ) : (
        <TextCard setup={setup[0] ?? null} cue={first} sideRef={side && sideRef ? `${t.side[side]}${colonOf(L.locale)}${sideRef}` : null} equipment={equipment} t={t} />
      )
  }
  return (
    <div ref={zone} data-visual-zone={s.kind} className="flex min-h-0 flex-1 flex-col items-center justify-center gap-2 overflow-hidden">
      {body}
    </div>
  )
}

/**
 * The still's width: what the zone allows after `textH` of text, at most `max` per frame (a strip of
 * `frames` shares the width, 6 px apart); 0 (none) when a frame would be under 88 px.
 */
function stillSize(box: { w: number; h: number }, textH: number, max: number, frames: number): number {
  if (box.w <= 0 || box.h <= 0 || frames <= 0) return 0
  const gaps = (frames - 1) * 6
  const frame = Math.floor(Math.min((box.w - gaps) / frames, box.h - textH - 8, max))
  return frame >= 88 ? frame * frames + gaps : 0
}

/** A text-only item (the on-court drills) or no room for the still: a clean card. */
function TextCard({ setup, cue, sideRef, equipment, t }: { setup: string | null; cue: string | null; sideRef: string | null; equipment: string | null; t: T }) {
  return (
    <div data-text-card="" className="flex max-h-full w-full flex-col gap-2 overflow-hidden rounded-xl border border-line bg-raised p-4 light:bg-surface">
      {sideRef && <p className="text-[16px] leading-snug font-semibold text-ink">{sideRef}</p>}
      {setup && <p className="line-clamp-3 text-[18px] leading-snug text-ink">{setup}</p>}
      {cue && <p className="line-clamp-3 text-[18px] leading-snug text-ink-2">{cue}</p>}
      {equipment && <p className="text-[16px] leading-tight text-ink-2">{tpl(t.needs, { what: equipment })}</p>}
    </div>
  )
}

/* ───────────────────────── The clock ───────────────────────── */

/** The hero's size: `--text-num-hero` (clamp(120px, min(40vw, 18vh), 168px)), fitted to the room left. */
function clockPx(w: number, h: number, chars: number, room: number): number {
  const hero = Math.min(168, Math.max(120, Math.min(0.4 * w, 0.18 * h)))
  const fit = room / (chars * 0.6)
  return Math.max(72, Math.floor(Math.min(hero, fit)))
}

function Clock({ s, t, w, h, onPlus }: { s: StretchScreen; t: T; w: number; h: number; onPlus: () => void }) {
  const text = formatClock(s.leftSec)
  const plus = s.kind === 'hold' && s.auto
  const pillW = 84
  const px = clockPx(w, h, text.length, w - 32 - (plus ? pillW + 12 : 0))
  return (
    <div className="flex w-full shrink-0 items-center justify-center gap-3" data-clock-row="">
      <span
        role="timer"
        aria-label={s.kind === 'hold' ? t.holdLeft : t.countdownLeft}
        data-hero="clock"
        dir="ltr"
        style={{ fontSize: `${px}px` }}
        className={cn('num leading-none font-bold tracking-tight [unicode-bidi:isolate]', s.paused ? 'text-ink-2' : 'text-ink')}
      >
        {text}
      </span>
      {plus && (
        <button
          type="button"
          onClick={onPlus}
          aria-label={t.plus10A11y}
          data-plus10=""
          style={{ width: pillW }}
          className="press inline-flex h-14 shrink-0 items-center justify-center gap-1 rounded-full border border-line bg-raised text-[20px] font-bold text-ink active:bg-press light:bg-surface"
        >
          <bdi dir="ltr" className="num">
            {t.plus10}
          </bdi>
          <span className="text-[15px] font-semibold text-ink-2">{t.plus10Unit}</span>
        </button>
      )}
    </div>
  )
}

/* ───────────────────────── Sub-line ───────────────────────── */

function SubLine({ s, t }: { s: StretchScreen; t: T }) {
  const L = useL()
  const parts: ReactNode[] = []
  if (s.kind === 'hold') {
    const nx = s.next
    if (nx?.kind === 'last') parts.push(<span key="n">{t.lastHold}</span>)
    else if (nx?.kind === 'side') parts.push(<span key="n">{nx.side && !nx.same ? tpl(t.nextSide, { side: t.side[nx.side] }) : t.againPlain}</span>)
    else if (nx?.kind === 'item')
      parts.push(
        <span key="n" className="min-w-0 truncate">
          {tpl(t.nextItem, { item: L.text(nx.exercise.name) })}
        </span>,
      )
    if (s.segment)
      parts.push(
        <span key="g">
          {tpl(t.segment, {
            n: <Num value={s.segment.n} />,
            m: <Num value={s.segment.m} />,
          })}
        </span>,
      )
  }
  return (
    <p data-sub-line="" className="flex min-h-6 max-w-full shrink-0 flex-nowrap items-center justify-center gap-x-1.5 overflow-hidden text-center text-[18px] leading-tight text-ink-2">
      {parts.flatMap((x, i) =>
        i === 0
          ? [x]
          : [
              <span key={`d${i}`} aria-hidden className="text-ink-3">
                ·
              </span>,
              x,
            ],
      )}
    </p>
  )
}

/* ───────────────────────── Big buttons ───────────────────────── */

function BigButton({ tone, icon, label, onPress, testid }: { tone: 'go' | 'tonal' | 'plain'; icon: ReactNode; label: string; onPress: () => void; testid: string }) {
  return (
    <button
      type="button"
      onClick={onPress}
      data-stretch-button={testid}
      className={cn(
        'press flex h-[88px] min-w-0 flex-1 select-none flex-col items-center justify-center gap-1 rounded-xl px-3 text-center outline-offset-4',
        'transition-[transform,opacity] duration-fast ease-spring active:opacity-90 motion-safe:active:scale-[0.985]',
        tone === 'go' ? 'border border-go-edge bg-go text-go-ink' : tone === 'tonal' ? 'border border-line bg-tonal text-ink' : 'border border-line bg-raised text-ink light:bg-surface',
      )}
    >
      <span aria-hidden className="[&_svg]:size-8">
        {icon}
      </span>
      <span className="max-w-full truncate text-[20px] leading-tight font-bold">{label}</span>
    </button>
  )
}

function Buttons({ s, t, onPause, onResume, onAdvance }: { s: StretchScreen; t: T; onPause: () => void; onResume: () => void; onAdvance: () => void }) {
  const countdown = s.kind === 'prep' || s.kind === 'switch' || s.kind === 'again'
  let row: ReactNode
  if (s.auto && (s.kind === 'hold' || countdown)) {
    const pr = s.paused ? (
      <BigButton tone="go" icon={<PlayIcon weight="fill" />} label={t.resume} onPress={onResume} testid="resume" />
    ) : (
      <BigButton tone="tonal" icon={<PauseIcon weight="fill" />} label={t.pause} onPress={onPause} testid="pause" />
    )
    const next =
      s.kind === 'hold' ? (
        <BigButton tone="plain" icon={<SkipForwardIcon weight="fill" />} label={t.skip} onPress={onAdvance} testid="skip" />
      ) : (
        <BigButton tone="plain" icon={<PlayIcon weight="bold" />} label={t.startNow} onPress={onAdvance} testid="start-now" />
      )
    row = (
      <>
        {pr}
        {next}
      </>
    )
  } else if (s.kind === 'hold') {
    row = <BigButton tone="go" icon={<StopIcon weight="fill" />} label={t.endHold} onPress={onAdvance} testid="end-hold" />
  } else {
    row = <BigButton tone="go" icon={<PlayIcon weight="fill" />} label={countdown ? t.startNow : t.startHold} onPress={onAdvance} testid="start-hold" />
  }
  return <div className="flex shrink-0 gap-3 px-4 pb-2">{row}</div>
}

function UtilityCell({ children, onClick, disabled, testid }: { children: ReactNode; onClick: () => void; disabled?: boolean; testid: string }) {
  return (
    <button
      type="button"
      onClick={disabled ? undefined : onClick}
      aria-disabled={disabled || undefined}
      data-utility={testid}
      className={cn('press flex h-14 min-w-[88px] flex-1 items-center justify-center gap-2 rounded-lg text-[16px] font-medium active:bg-press', disabled ? 'text-ink-3' : 'text-ink')}
    >
      {children}
    </button>
  )
}

/* ───────────────────────── helpers ───────────────────────── */

/** The clock's anchor: digits change on whole seconds from the countdown's end or the hold's start. */
function clockAnchor(state: FocusState, plan: FocusPlan): number {
  const c = state.cursor
  if (c.phase === 'rest' && c.restEndsAt != null) return c.restEndsAt
  if (c.phase === 'working') return c.phaseStartedAt
  return plan.startedAt
}

/** Date.now() at render, re-rendering on the next whole second counted from `anchor`. */
function useAlignedNow(anchor: number): number {
  const [, wake] = useReducer((n: number) => n + 1, 0)
  const now = Date.now()
  useEffect(() => {
    const ms = (((anchor - now) % 1000) + 1000) % 1000 || 1000
    const h = setTimeout(wake, ms + 15)
    return () => clearTimeout(h)
  })
  return now
}

/** The element's content box, measured on layout and on resize. */
function useBox(ref: RefObject<HTMLElement | null>, key: string): { w: number; h: number } {
  const [box, setBox] = useState({ w: 0, h: 0 })
  useLayoutEffect(() => {
    const el = ref.current
    if (!el) return
    const read = () => {
      const w = el.clientWidth
      const h = el.clientHeight
      setBox((b) => (b.w === w && b.h === h ? b : { w, h }))
    }
    read()
    if (typeof ResizeObserver === 'undefined') return
    const ro = new ResizeObserver(read)
    ro.observe(el)
    return () => ro.disconnect()
  }, [ref, key])
  return box
}

/** One polite line per state change (§3.12); never the countdown itself. */
function useAnnouncement(s: StretchScreen, t: T): string {
  const key = `${s.kind}|${s.set?.setId ?? ''}|${s.paused}`
  const [text, setText] = useState('')
  const ref = useRef<string | null>(null)
  useEffect(() => {
    if (ref.current === key) return
    const first = ref.current == null
    ref.current = key
    if (first) return
    const side = s.side ? ` · ${t.side[s.side]}` : ''
    if (s.kind === 'done') setText(t.sayDone)
    else if (s.paused) setText(t.sayPaused)
    else if (s.kind === 'hold') setText(`${t.sayHold}${side}`)
    else if (s.kind === 'switch') setText(`${t.saySwitch}${side}`)
    else if (s.kind === 'prep') setText(t.sayGetReady)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key])
  return text
}
