/**
 * Training-day reminders: which notifications to schedule, as pure data (spec §4).
 * The native side (`@/native/reminders`) turns these into local notifications; this module
 * knows nothing about Capacitor, ids or channels.
 *
 * Shape: one ONE-SHOT notification per training day for the next `REMINDER_HORIZON_DAYS`
 * days (not a native weekly repeat), rebuilt on every app start / resume and every change of
 * the active program, its schedule or the language. That lets today's reminder be dropped
 * once today's workout is done or running (a 7:00 session never gets an 18:00 nudge), and
 * keeps every `at` a plain local wall-clock time on its own date, so DST never shifts it.
 * Without the app being opened at all, reminders keep coming for four weeks.
 */
import { addDays, dayKey, startOfDay } from '@/core/dates'
import type { Locale, Program } from '@/core/types'
import { programStrings } from '@/features/programs/strings'
import { parseTime, reminderOf, resolveDays, scheduleOf, weekdayOf, type WeekdayIndex } from './schedule'
import { scheduleStrings } from './strings'

/** Days ahead that get a scheduled reminder. */
export const REMINDER_HORIZON_DAYS = 28

/** Body length cap (one line on most lock screens, the full text when expanded). */
const BODY_MAX = 90

export interface ReminderSpec {
  /** Calendar days from the day of `now` (0 = today). The native id is derived from it. */
  dayOffset: number
  /** Local wall-clock time of the reminder (epoch ms). */
  at: number
  day: string
  weekday: WeekdayIndex
  workoutId: string
  title: string
  body: string
}

export interface ReminderInput {
  /** The ACTIVE program (only its schedule reminds). */
  program: Pick<Program, 'id' | 'schedule' | 'workouts'> | null | undefined
  locale: Locale
  now: number
  /** Today's workout is already done or in progress: no reminder today. */
  skipToday?: boolean
  horizonDays?: number
}

/** "חזה · יד אחורית · כתפיים" → "חזה, יד אחורית, כתפיים" (the notification reads as one sentence). */
export function focusList(focus: string | null | undefined): string {
  return (focus ?? '')
    .split(/\s*[·•|]\s*/u)
    .map((s) => s.trim())
    .filter(Boolean)
    .join(', ')
}

/** "היום: אימון A · חזה, יד אחורית, כתפיים", cut at a word with "…" when long. */
export function reminderBody(workout: { name: string; focus?: string }, locale: Locale): string {
  const t = scheduleStrings[locale]
  const heading = programStrings[locale].workout(workout.name)
  const full = t.notifBody(heading, focusList(workout.focus))
  if (full.length <= BODY_MAX) return full
  const cut = full.slice(0, BODY_MAX - 1)
  const space = cut.search(/[\s,]+\S*$/u)
  return `${(space > BODY_MAX / 2 ? cut.slice(0, space) : cut).replace(/[\s,·]+$/u, '')}…`
}

/** The reminders to have scheduled right now (empty = none: off, rotation, no program, no training day). */
export function buildReminderSpecs({ program, locale, now, skipToday, horizonDays = REMINDER_HORIZON_DAYS }: ReminderInput): ReminderSpec[] {
  if (!program) return []
  const schedule = scheduleOf(program)
  if (schedule.mode !== 'weekdays') return []
  const reminder = reminderOf(schedule)
  const time = parseTime(reminder.time)
  if (!reminder.enabled || !time) return []
  const days = resolveDays(program)
  const t = scheduleStrings[locale]
  const today = startOfDay(now)
  const out: ReminderSpec[] = []
  for (let k = 0; k < horizonDays; k++) {
    if (k === 0 && skipToday) continue
    const start = addDays(today, k)
    const weekday = weekdayOf(start)
    const workoutId = days[weekday].workoutId
    if (!workoutId) continue
    const d = new Date(start)
    d.setHours(time.hour, time.minute, 0, 0)
    const at = d.getTime()
    // Already past (or about to be): never fire a stale reminder right away.
    if (at <= now + 30_000) continue
    const workout = program.workouts.find((w) => w.id === workoutId)!
    out.push({ dayOffset: k, at, day: dayKey(start), weekday, workoutId, title: t.notifTitle, body: reminderBody(workout, locale) })
  }
  return out
}

/** Name and description of the Android notification channel, in the app language. */
export function reminderChannel(locale: Locale): { name: string; description: string } {
  const t = scheduleStrings[locale]
  return { name: t.channelName, description: t.channelDescription }
}
