/**
 * Program editor: "Training days" — rotation or fixed days. Fixed days: 7 day chips in the
 * display week (`weekStartFor`: Sunday first in Hebrew, Monday first in English, unless the
 * lifter picked a day in Settings; stored Sunday = 0), each opening
 * a picker (a workout or rest), quick presets, and the training-day reminder (switch + time).
 * Saved on `Program.schedule` through the program save path (schedule/data.ts).
 */
import { useEffect, useRef, useState } from 'react'
import type { Locale, Program, ProgramWorkout, WeekdayPlan } from '@/core/types'
import { useSettings } from '@/app/settings'
import { useL, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { openReminderSettings, reminderPermission, remindersSupported, requestReminderPermission, type ReminderPermission } from '@/native/reminders'
import { Button, DayTag, ListGroup, ListRow, Num, SegmentedControl, Sheet, toastUndo } from '@/ui'
import { cn } from '@/ui/cn'
import { BellIcon, CheckIcon, LightningIcon, WarningCircleIcon } from '@/ui/icons'
import { fieldClass } from '@/ui/TextField'
import { Interp } from '@/features/programs/components/Interp'
import { ListGroupShell } from '@/features/programs/components/ListShell'
import { plateLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { restoreSchedule, snapshotSchedule, updateSchedule } from '../data'
import { chipDayName, weekdayName } from '../format'
import { CELL, NARROW_MARK, NARROW_NAME, NARROW_PLATE, WIDE_NAME } from './plates'
import {
  defaultWeekdays,
  displayOrder,
  planDays,
  PRESET_OFFSETS,
  PRESETS,
  presetDays,
  reminderOf,
  resolveDays,
  ROTATION,
  scheduleOf,
  withDay,
  type PresetKind,
  type WeekdayIndex,
} from '../schedule'
import { scheduleStrings } from '../strings'
import { weekStartFor } from '@/features/progress/lib/weeks'

type Mode = 'rotation' | 'weekdays'

export function ScheduleSection({
  program,
  className,
  chips = true,
  title,
}: {
  program: Program
  className?: string
  /** false: no day chips (the weekly plan screen shows the days itself). */
  chips?: boolean
  title?: string
}) {
  const t = useStrings(scheduleStrings)
  const { locale } = useL()
  const settings = useSettings()
  const weekStart = weekStartFor(locale, settings.weekStartsOn)
  const schedule = scheduleOf(program)
  const weekdays = schedule.mode === 'weekdays'
  // The last fixed days of this visit: switching to rotation and back brings them back.
  const lastDays = useRef<WeekdayPlan | null>(null)
  if (schedule.mode === 'weekdays') lastDays.current = planDays(schedule)
  const lastReminder = useRef(reminderOf(schedule))
  if (schedule.mode === 'weekdays') lastReminder.current = reminderOf(schedule)

  const [picking, setPicking] = useState<WeekdayIndex | null>(null)
  const [pickOpen, setPickOpen] = useState(false)
  const [fillOpen, setFillOpen] = useState(false)

  const resolved = resolveDays(program)
  const stale = displayOrder(weekStart).filter((d) => resolved[d].stale)

  // History (schedule/data.ts): only switching the fixed days on starts the plan afresh; a day
  // pick or a quick fill dates just the weekdays it changed, and an undo puts everything back,
  // so a small edit never wipes this week's done / missed days.
  const setMode = (mode: Mode) => {
    if (mode === schedule.mode) return
    if (mode === 'rotation') {
      const snap = snapshotSchedule(program.id)
      void updateSchedule(program.id, () => ROTATION)
      toastUndo(t.backToRotation, () => void snap.then((x) => restoreSchedule(program.id, x)))
      return
    }
    const days = lastDays.current ?? defaultWeekdays(program, weekStart).days
    const r = lastReminder.current
    void updateSchedule(program.id, () => ({ mode: 'weekdays', days, ...(r.enabled ? { reminder: r } : {}) }), { planStarts: true })
  }

  const pick = (weekday: WeekdayIndex, workoutId: string | null) => {
    select()
    setPickOpen(false)
    void updateSchedule(program.id, (s) => (s.mode === 'weekdays' ? { ...s, days: withDay(planDays(s), weekday, workoutId) } : s))
  }

  const fill = (kind: PresetKind) => {
    select()
    setFillOpen(false)
    const snap = snapshotSchedule(program.id)
    void updateSchedule(program.id, (s, p) =>
      s.mode === 'weekdays' ? { ...s, days: presetDays(kind, p.workouts.map((w) => w.id), weekStart) } : s,
    )
    toastUndo(t.daysUpdated, () => void snap.then((x) => restoreSchedule(program.id, x)))
  }

  return (
    <>
      <ListGroupShell title={title ?? t.section} footer={weekdays ? undefined : t.rotationFooter} className={className}>
        <div className="px-4">
          <SegmentedControl<Mode>
            label={t.modeLabel}
            value={schedule.mode}
            onValueChange={setMode}
            options={[
              { value: 'rotation', label: t.modeRotation },
              { value: 'weekdays', label: t.modeWeekdays },
            ]}
          />
        </div>
        {weekdays && chips && (
          <>
            <DayChips
              program={program}
              weekStart={weekStart}
              onOpen={(d) => {
                setPicking(d)
                setPickOpen(true)
              }}
            />
            <p className="px-4 pt-2 text-caption text-ink-3">{t.weekdaysFooter}</p>
          </>
        )}
        {weekdays && (
          <>
            {stale.length > 0 && (
              <p className="flex gap-2 px-4 pt-2 text-caption text-ink-2">
                <WarningCircleIcon aria-hidden size={18} className="mt-px shrink-0" />
                <span>
                  {stale.length === 1
                    ? t.staleOne(weekdayName(stale[0], locale))
                    : t.staleMany(stale.map((d) => weekdayName(d, locale)).join(', '))}
                </span>
              </p>
            )}
            <div className="px-4 pt-3">
              <Button variant="secondary" block icon={<LightningIcon />} onClick={() => setFillOpen(true)}>
                {t.quickFill}
              </Button>
            </div>
          </>
        )}
      </ListGroupShell>

      {weekdays && <ReminderGroup program={program} />}

      {picking != null && (
        <DayPickerSheet
          open={pickOpen}
          onOpenChange={setPickOpen}
          title={weekdayName(picking, locale)}
          workouts={program.workouts}
          value={resolved[picking].workoutId}
          onPick={(id) => pick(picking, id)}
        />
      )}
      <QuickFillSheet open={fillOpen} onOpenChange={setFillOpen} program={program} weekStart={weekStart} onPick={fill} />
    </>
  )
}

/* ───────────────────────── Day chips ───────────────────────── */

function DayChips({ program, weekStart, onOpen }: { program: Program; weekStart: 0 | 1; onOpen: (d: WeekdayIndex) => void }) {
  const t = useStrings(scheduleStrings)
  const p = useStrings(programStrings)
  const { locale } = useL()
  const resolved = resolveDays(program)
  return (
    // 7 across with no page scroll: ≥ 44 px each from 360 px up (gaps included).
    <ul role="list" className="mt-3 grid grid-cols-7 gap-1 px-3">
      {displayOrder(weekStart).map((d) => {
        const day = resolved[d]
        const index = day.workoutId ? program.workouts.findIndex((w) => w.id === day.workoutId) : -1
        const workout = index >= 0 ? program.workouts[index] : null
        const what = workout ? p.workout(workout.name) : day.stale ? t.deletedWorkout : t.rest
        return (
          <li key={d} className={cn('min-w-0', CELL)}>
            <button
              type="button"
              aria-label={t.dayChip(weekdayName(d, locale), what)}
              onClick={() => onOpen(d)}
              className={cn(
                'press flex min-h-[4.75rem] w-full select-none flex-col items-center justify-center gap-2 rounded-md border py-2',
                'outline-offset-2 transition-colors duration-fast active:bg-press',
                workout ? 'border-control' : 'border-line',
              )}
            >
              <span aria-hidden className={cn('text-caption', workout ? 'font-semibold text-ink' : 'text-ink-2')}>
                <ChipDayName weekday={d} locale={locale} />
              </span>
              <span aria-hidden className="grid h-7 place-items-center">
                {workout ? (
                  <DayTag index={index} label={plateLabel(workout.name, index)} className={NARROW_PLATE} />
                ) : day.stale ? (
                  <WarningCircleIcon size={22} className="text-ink-2" />
                ) : (
                  <RestMark className={NARROW_MARK} />
                )}
              </span>
            </button>
          </li>
        )
      })}
    </ul>
  )
}

/** A rest day: an empty slot the size of a day plate. */
/** "Mon", or "M" when the chip is too narrow for the text size (plates.ts). */
function ChipDayName({ weekday, locale }: { weekday: WeekdayIndex; locale: Locale }) {
  const name = chipDayName(weekday, locale)
  const letter = weekdayName(weekday, locale, 'narrow')
  if (letter === name) return name
  return (
    <>
      <span className={WIDE_NAME}>{name}</span>
      <span className={NARROW_NAME}>{letter}</span>
    </>
  )
}

export function RestMark({ className }: { className?: string }) {
  return <span aria-hidden className={cn('block size-7 rounded-sm border-[1.5px] border-dashed border-control', className)} />
}

/* ───────────────────────── Pickers ───────────────────────── */

const rowLine =
  "relative after:pointer-events-none after:absolute after:bottom-0 after:end-0 after:start-4 after:h-px after:bg-line after:content-[''] last:after:hidden"
const rowButton =
  'flex min-h-14 w-full select-none items-center gap-3 px-4 py-2 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press'

function DayPickerSheet({
  open,
  onOpenChange,
  title,
  workouts,
  value,
  onPick,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: string
  workouts: ProgramWorkout[]
  value: string | null
  onPick: (workoutId: string | null) => void
}) {
  const t = useStrings(scheduleStrings)
  const p = useStrings(programStrings)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={title} description={t.pickDescription}>
      <ul role="list" className="-mx-4 flex flex-col border-y border-line">
        {workouts.map((w, i) => (
          <li key={w.id} className={rowLine}>
            <button type="button" aria-pressed={value === w.id} onClick={() => onPick(w.id)} className={rowButton}>
              <DayTag index={i} label={plateLabel(w.name, i)} />
              <span className="flex min-w-0 flex-1 flex-col">
                <span className="truncate text-body font-medium text-ink">{p.workout(w.name)}</span>
                {w.focus && <span className="truncate text-caption text-ink-2">{w.focus}</span>}
              </span>
              <CheckIcon aria-hidden weight="bold" className={cn('size-5 shrink-0 text-ink', value !== w.id && 'invisible')} />
            </button>
          </li>
        ))}
        <li className={rowLine}>
          <button type="button" aria-pressed={value === null} onClick={() => onPick(null)} className={rowButton}>
            <RestMark />
            <span className="min-w-0 flex-1 truncate text-body font-medium text-ink">{t.rest}</span>
            <CheckIcon aria-hidden weight="bold" className={cn('size-5 shrink-0 text-ink', value !== null && 'invisible')} />
          </button>
        </li>
      </ul>
    </Sheet>
  )
}

function QuickFillSheet({
  open,
  onOpenChange,
  program,
  weekStart,
  onPick,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  program: Program
  weekStart: 0 | 1
  onPick: (kind: PresetKind) => void
}) {
  const t = useStrings(scheduleStrings)
  const { locale } = useL()
  const ids = program.workouts.map((w) => w.id)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.quickFill} description={t.quickFillDescription}>
      <ul role="list" className="-mx-4 flex flex-col border-y border-line">
        {PRESETS.map((kind) => {
          const days = presetDays(kind, ids, weekStart)
          const pattern = displayOrder(weekStart).filter((d) => days[d])
          return (
            <li key={kind} className={rowLine}>
              <button type="button" onClick={() => onPick(kind)} className={rowButton}>
                <span className="flex min-w-0 flex-1 flex-col gap-1">
                  <span className="text-body font-medium text-ink">
                    {kind === 'everyOther' ? (
                      t.presetEveryOther
                    ) : (
                      <Interp text={t.presetDays} values={{ n: <Num value={PRESET_OFFSETS[kind].length} /> }} />
                    )}
                  </span>
                  <span className="flex flex-wrap gap-x-3 gap-y-1 text-caption text-ink-2">
                    {pattern.map((d) => {
                      const i = program.workouts.findIndex((w) => w.id === days[d])
                      return (
                        <span key={d} className="inline-flex items-center gap-1">
                          <span>{chipDayName(d, locale)}</span>
                          <DayTag index={i} label={plateLabel(program.workouts[i].name, i)} size="sm" />
                        </span>
                      )
                    })}
                  </span>
                </span>
              </button>
            </li>
          )
        })}
      </ul>
    </Sheet>
  )
}

/* ───────────────────────── Reminder ───────────────────────── */

function ReminderGroup({ program }: { program: Program }) {
  const t = useStrings(scheduleStrings)
  const { activeProgramId } = useSettings()
  const active = program.id === activeProgramId
  const reminder = reminderOf(program.schedule)
  const native = remindersSupported()
  const [permission, setPermission] = useState<ReminderPermission | null>(null)
  const [time, setTime] = useState(reminder.time)
  const [lastTime, setLastTime] = useState(reminder.time)
  if (reminder.time !== lastTime) {
    setLastTime(reminder.time)
    setTime(reminder.time)
  }

  // Permission state to explain a silent reminder (re-read when the app comes back from settings).
  useEffect(() => {
    if (!native || !reminder.enabled) return
    let live = true
    const read = () => void reminderPermission().then((p) => live && setPermission(p))
    read()
    document.addEventListener('visibilitychange', read)
    return () => {
      live = false
      document.removeEventListener('visibilitychange', read)
    }
  }, [native, reminder.enabled])

  const save = (patch: Partial<{ enabled: boolean; time: string }>) =>
    updateSchedule(program.id, (s) =>
      s.mode === 'weekdays' ? { ...s, reminder: { ...reminderOf(s), ...patch } } : s,
    )

  const toggle = async (on: boolean) => {
    // Ask in context (this tap), before saving, so the first sync already has the permission.
    if (on && native) setPermission(await requestReminderPermission())
    await save({ enabled: on })
  }

  // Only the active program reminds (native/reminders.ts): say so on any other program.
  const footer =
    [!active && t.reminderActiveOnly, !native ? t.reminderWeb : reminder.enabled && permission === 'denied' ? t.reminderDenied : null]
      .filter(Boolean)
      .join(' ') || undefined

  return (
    <ListGroup className="mt-6" footer={footer}>
      <ListRow icon={<BellIcon />} label={t.reminder} switch={{ checked: reminder.enabled, onCheckedChange: (v) => void toggle(v) }} />
      {reminder.enabled && (
        <ListRow
          label={<label htmlFor={`reminder-time-${program.id}`}>{t.reminderTime}</label>}
          // As the row's detail, the field drops under its label when both do not fit on one
          // line (large text) instead of squeezing the label.
          detail={
            // fieldClass is w-full: the wrapper sets the width.
            <span className="block w-[8.5rem] max-w-full">
              <input
                id={`reminder-time-${program.id}`}
                type="time"
                step={300}
                required
                value={time}
                dir="ltr"
                onChange={(e) => {
                  // The Android picker commits once ("Set"); typing on a desktop commits complete values only.
                  const v = e.target.value
                  setTime(v)
                  if (v && v !== reminder.time) void save({ time: v })
                }}
                className={cn(
                  fieldClass,
                  'num h-11 px-3 text-center [color-scheme:dark] light:[color-scheme:light]',
                )}
              />
            </span>
          }
        />
      )}
      {reminder.enabled && native && permission === 'denied' && (
        <ListRow label={t.openSettings} onClick={() => void openReminderSettings()} chevron />
      )}
    </ListGroup>
  )
}

