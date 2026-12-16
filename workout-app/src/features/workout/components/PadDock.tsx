/**
 * The NumberPad docked at the bottom of the workout screen (stacked above the
 * rest dock when a rest is running). Edits one cell at a time; every key is
 * written to the DB immediately. The draft starts as the ghost so ± steps from
 * what the lifter sees, while the first digit replaces it (NumberPad editKey).
 *
 * Screen readers hear the value as it is typed (polite live readout). At large text the
 * dock is capped below the screen height with its header pinned, the keys shrink with the
 * viewport, the header shows the value being typed, and the rest countdown folds into the
 * header (the page hides the rest dock meanwhile), so nothing the lifter needs is off-screen.
 *
 * The last field of an open set (reps; the time of a timed set) has "✓ רישום" for its action key:
 * one tap saves what was typed, ticks the set and starts the rest (the page closes the pad), like
 * the row's ✓. A ticked set keeps "Next" (to the next open set) or "Done".
 *
 * Keyboard: opening the pad moves focus into it (the region), and Tab from the edited cell goes
 * to the pad's controls and on to the rest of the row (as if the pad sat right after the cell).
 * Typed digits, Backspace and Enter (= Next) only reach the pad while focus is inside it, on the
 * edited cell or nowhere; Enter on any other control (✓, Finish…) keeps its own meaning, and
 * Enter on a pad key presses that key. Escape closes the pad and returns focus to the cell.
 */
import { useEffect, useRef, useState, type KeyboardEvent as ReactKeyboardEvent } from 'react'
import { useOverlay } from '@/app/overlays'
import { updateSet } from '@/core/repo'
import type { ExerciseDef, Units, WorkoutSet } from '@/core/types'
import { formatWeightPlain, fromDisplay, fromDisplayClean, parseDecimal, stepFor } from '@/core/units'
import { useLargeText, useRestClock } from '@/features/timer/api'
import { useStrings } from '@/i18n'
import { RestCount, restCountText, useRestDisplay } from '@/features/timer/RestCount'
import { CalculatorIcon, CheckIcon, TimerIcon, XIcon } from '@/ui/icons'
import { IconButton } from '@/ui/IconButton'
import { m, spring } from '@/ui/motion'
import { NumberPad } from '@/ui/NumberPad'
import { Num } from '@/ui/Num'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { useUnitLabel } from '@/ui/units'
import type { PadField } from '../context'
import type { Values } from '../logic'
import { workoutStrings } from '../strings'
import { tpl } from '../tpl'

const BARBELLS: ExerciseDef['equipment'][] = ['barbell', 'ez-bar', 'smith']
/**
 * Large text: header buttons stay at the 44 px touch minimum instead of growing with the text
 * (important: IconButton's own size-11 would otherwise win on source order).
 */
const SMALL_ICON_BUTTON = 'size-[44px]! [&_svg]:size-6!'

export interface PadDockProps {
  set: WorkoutSet
  field: PadField
  ex: ExerciseDef
  exerciseName: string
  number: number
  ghost: Values | undefined
  incrementKg: number
  units: Units
  /** Move to the next field/set; null on the very last field (shows "Done"). */
  onNext: (() => void) | null
  /**
   * The last field of an open set: "✓ רישום" ticks it with the typed value (passed along, so a
   * value typed a moment ago is never lost to a stale read). Takes the place of Next.
   */
  onLog?: ((typed: Partial<Values>) => void) | null
  onClose: () => void
  onPlates: (targetKg: number | null) => void
  /** Pause hardware-keyboard capture while another layer (plates sheet) is on top. */
  captureKeyboard: boolean
}

function initialDraft(set: WorkoutSet, field: PadField, ghost: Values | undefined, units: Units): string {
  if (field === 'weight') {
    const kg = set.weightKg ?? ghost?.weightKg ?? null
    return kg == null || kg === 0 ? '' : formatWeightPlain(Math.abs(kg), units)
  }
  if (field === 'reps') {
    const r = set.reps ?? ghost?.reps ?? null
    return r == null ? '' : String(r)
  }
  const d = set.durationSec ?? ghost?.durationSec ?? null
  return d == null ? '' : String(d)
}

export function PadDock(props: PadDockProps) {
  const { set, field, ex, exerciseName, number, ghost, incrementKg, units, onNext, onLog, onClose, onPlates, captureKeyboard } = props
  const t = useStrings(workoutStrings)
  const unit = useUnitLabel()
  const compact = useLargeText()
  const key = `${set.id}:${field}`
  const bw = ex.logType === 'bodyweight_reps'

  // Reset the draft whenever the target cell changes (derived-state pattern).
  const [draftKey, setDraftKey] = useState(key)
  const [draft, setDraft] = useState(() => initialDraft(set, field, ghost, units))
  const [assist, setAssist] = useState(() => (set.weightKg ?? ghost?.weightKg ?? 0) < 0)
  if (draftKey !== key) {
    setDraftKey(key)
    setDraft(initialDraft(set, field, ghost, units))
    setAssist((set.weightKg ?? ghost?.weightKg ?? 0) < 0)
  }

  useOverlay(true, onClose)

  /* ── keyboard + focus ── */

  const [root, setRoot] = useState<HTMLDivElement | null>(null)
  const [focused, setFocused] = useState<Element | null>(() => document.activeElement)
  useEffect(() => {
    const update = () => setFocused(document.activeElement)
    document.addEventListener('focusin', update)
    document.addEventListener('focusout', update)
    return () => {
      document.removeEventListener('focusin', update)
      document.removeEventListener('focusout', update)
    }
  }, [])
  const isCell = (el: Element | null, setId = set.id, f: PadField = field) =>
    !!el && el.getAttribute('data-field') === f && el.closest('[data-set-id]')?.getAttribute('data-set-id') === setId
  const focusOk = !focused || focused === document.body || !!root?.contains(focused) || isCell(focused)
  const capture = captureKeyboard && focusOk

  // The pad takes focus when it opens.
  useEffect(() => {
    root?.focus({ preventScroll: true })
  }, [root])

  // Next moved the edit to another cell: a cell that had focus hands it on, so the focus ring
  // and the edited cell never disagree.
  const focusKey = useRef(key)
  useEffect(() => {
    if (focusKey.current === key) return
    focusKey.current = key
    const a = document.activeElement
    if (a?.hasAttribute('data-field') && a.closest('[data-set-id]')) cellOf(set.id, field)?.focus({ preventScroll: true })
  }, [key, set.id, field])

  /** Close, handing focus back to the edited cell when it was in the pad. */
  const close = () => {
    const a = document.activeElement
    if (!a || a === document.body || root?.contains(a)) cellOf(set.id, field)?.focus({ preventScroll: true })
    onClose()
  }

  useEffect(() => {
    if (!captureKeyboard) return
    const onKey = (e: KeyboardEvent) => {
      if (e.defaultPrevented || e.metaKey || e.ctrlKey || e.altKey || !root) return
      const a = document.activeElement
      const inPad = !!a && root.contains(a)
      if (e.key === 'Escape' && (inPad || isCell(a) || !a || a === document.body)) {
        e.preventDefault()
        close()
        return
      }
      if (e.key !== 'Tab') return
      const own = tabbables(root)
      if (!e.shiftKey && isCell(a) && own.length) {
        // Cell → pad.
        e.preventDefault()
        own[0].focus()
      } else if (e.shiftKey && inPad && (a === root || a === own[0])) {
        // Pad → back to the cell.
        const cell = cellOf(set.id, field)
        if (cell) {
          e.preventDefault()
          cell.focus()
        }
      } else if (!e.shiftKey && inPad && a === own[own.length - 1]) {
        // Pad → whatever follows the cell on the page.
        const cell = cellOf(set.id, field)
        const after = cell && tabbables(document.body).find((x) => !root.contains(x) && cell.compareDocumentPosition(x) & Node.DOCUMENT_POSITION_FOLLOWING)
        if (after) {
          e.preventDefault()
          after.focus()
        }
      }
    }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  })

  // Enter on a pad key presses that key; it must not also reach the pad's "Next" shortcut.
  const onKeyDown = (e: ReactKeyboardEvent<HTMLDivElement>) => {
    if (e.key === 'Enter' && e.target !== e.currentTarget && (e.target as Element).closest('button')) e.stopPropagation()
  }

  const persistWeight = (str: string, negative: boolean) => {
    const v = parseDecimal(str)
    // 6 decimals (fromDisplayClean): an lb entry must read back as the number typed, or later
    // suggestions take it for a load entered in kg and re-snap it. `|| 0` keeps 0 from turning -0.
    const kg = v == null ? null : fromDisplayClean(v, units) * (negative ? -1 : 1) || 0
    void updateSet(set.id, { weightKg: kg })
  }

  const change = (str: string) => {
    setDraft(str)
    if (field === 'weight') persistWeight(str, bw && assist)
    else if (field === 'reps') {
      const v = parseDecimal(str)
      void updateSet(set.id, { reps: v == null ? null : Math.round(v) })
    } else {
      const v = parseDecimal(str)
      void updateSet(set.id, { durationSec: v == null ? null : Math.round(v) })
    }
  }

  const setMode = (negative: boolean) => {
    if (negative === assist) return
    setAssist(negative)
    if (draft !== '') persistWeight(draft, negative)
  }

  const fieldLabel =
    field === 'weight'
      ? bw
        ? assist
          ? t.padAssisted
          : t.padAdded
        : ex.perHand
          ? t.padWeightPerHand
          : t.padWeight
      : field === 'reps'
        ? t.padReps
        : t.padTime
  const valueUnit = field === 'weight' ? unit : field === 'duration' ? t.colTime : undefined
  const signedDraft = draft && field === 'weight' && bw ? `${assist ? '−' : '+'}${draft}` : draft
  const readout = `${fieldLabel}: ${signedDraft ? `${signedDraft}${valueUnit ? ` ${valueUnit}` : ''}` : t.cellEmpty}`
  const step = field === 'weight' ? stepFor(units, incrementKg) : field === 'reps' ? 1 : 5
  const showPlates = field === 'weight' && BARBELLS.includes(ex.equipment)
  const log = onLog
    ? () => {
        const v = parseDecimal(draft)
        const n = v == null ? null : Math.round(v)
        // The tick closes the pad: hand focus back to the edited cell first (as Done does), or it
        // is lost with the key that held it.
        const a = document.activeElement
        if (!a || a === document.body || root?.contains(a)) cellOf(set.id, field)?.focus({ preventScroll: true })
        onLog(field === 'reps' ? { reps: n } : field === 'duration' ? { durationSec: n } : {})
      }
    : null

  return (
    <m.div
      ref={setRoot}
      role="region"
      tabIndex={-1}
      onKeyDown={onKeyDown}
      aria-label={`${exerciseName}, ${fieldLabel}`}
      initial={{ y: '100%' }}
      animate={{ y: 0 }}
      transition={spring.moderate}
      className="fixed inset-x-0 z-timer flex max-h-[calc(100dvh-var(--rest-dock-h,0px)-var(--safe-top)-8rem)] flex-col border-t border-line bg-raised shadow-overlay outline-offset-[-2px] light:border-t-0"
      style={{ bottom: 'var(--rest-dock-h, 0px)' }}
    >
      <span className="sr-only" aria-live="polite">
        {readout}
      </span>
      <div className="mx-auto flex min-h-0 w-full max-w-xl flex-col px-2 pb-[calc(0.5rem+var(--safe-bottom))]">
        <div className="flex min-h-12 shrink-0 items-center gap-2 ps-2">
          {compact ? (
            // Large text: the edited cell may be scrolled away, so the value being typed is shown
            // here; the set number and the folded rest countdown go on a caption line.
            <div className="min-w-0 flex-1">
              <p className="truncate text-label text-ink">
                {fieldLabel} <Num value={signedDraft || null} className="font-bold" />
              </p>
              <p className="flex min-w-0 items-center gap-2 text-caption text-ink-2">
                <span className="truncate">{tpl(t.setLabelTpl, { n: <Num value={number} /> })}</span>
                <MiniRest />
              </p>
            </div>
          ) : (
            <p className="min-w-0 flex-1 truncate text-label text-ink">
              {tpl(t.padContext, { n: <Num value={number} />, field: fieldLabel })}
              <span className="font-normal text-ink-2"> · {exerciseName}</span>
            </p>
          )}
          {field === 'weight' && bw && (
            <SegmentedControl
              label={t.loadMode}
              block={false}
              value={assist ? 'assist' : 'added'}
              onValueChange={(v) => setMode(v === 'assist')}
              options={[
                { value: 'added', label: `+ ${t.padAdded}` },
                { value: 'assist', label: `− ${t.padAssisted}` },
              ]}
            />
          )}
          {showPlates && (
            <IconButton
              label={t.plates}
              icon={<CalculatorIcon />}
              className={compact ? SMALL_ICON_BUTTON : undefined}
              onClick={() => {
                const v = parseDecimal(draft)
                onPlates(v == null ? null : fromDisplay(v, units))
              }}
            />
          )}
          <IconButton
            label={t.padClose}
            icon={<XIcon />}
            onClick={close}
            className={compact ? SMALL_ICON_BUTTON : undefined}
          />
        </div>
        <NumberPad
          // Keys follow the viewport height (56 px on normal phones, shorter at large text) so the
          // dock never grows taller than the screen.
          className="min-h-0 shrink overflow-y-auto auto-rows-[min(3.5rem,max(44px,9dvh))] [&>*]:h-auto"
          value={draft}
          onValueChange={change}
          editKey={key}
          step={step}
          allowDecimal={field === 'weight'}
          maxDecimals={field === 'weight' ? 2 : 0}
          maxIntegerDigits={field === 'weight' ? 4 : 3}
          onNext={log ?? onNext ?? undefined}
          onDone={log || onNext ? undefined : close}
          nextLabel={log ? t.padLog : t.padNext}
          nextIcon={log ? <CheckIcon weight="bold" /> : undefined}
          nextTone={log ? 'go' : 'primary'}
          doneLabel={t.padDone}
          captureKeyboard={capture}
        />
      </div>
    </m.div>
  )
}

/** The value cell of a set row (SetRow marks them with data-field). */
function cellOf(setId: string, field: PadField): HTMLElement | null {
  return document.querySelector<HTMLElement>(`[data-set-id="${CSS.escape(setId)}"] [data-field="${field}"]`)
}

/** Keyboard-reachable controls inside `scope`, in document order. */
function tabbables(scope: Element): HTMLElement[] {
  return [
    ...scope.querySelectorAll<HTMLElement>('button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])'),
  ].filter((el) => !el.hasAttribute('disabled') && el.tabIndex >= 0 && el.getClientRects().length > 0)
}

/** The rest countdown, folded into the keypad header while the rest dock is hidden (large text). */
function MiniRest() {
  const clock = useRestClock()
  const t = useStrings(workoutStrings)
  const d = useRestDisplay()
  if (!clock.active) return null
  return (
    <span
      role="timer"
      aria-label={`${t.restLabel} ${restCountText(clock.remainingSec, clock.totalSec, d)}`}
      className="inline-flex shrink-0 items-center gap-1"
    >
      <TimerIcon size={16} aria-hidden />
      <RestCount leftSec={clock.remainingSec} totalSec={clock.totalSec} condensed={false} />
    </span>
  )
}
