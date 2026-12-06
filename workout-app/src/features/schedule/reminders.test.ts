import { afterAll, describe, expect, it } from 'vitest'
import type { Program, ProgramSchedule, WeekdayPlan } from '@/core/types'
import {
  isReminderId,
  REMINDER_CHANNEL_ID,
  REMINDER_ID_BASE,
  REMINDER_ID_COUNT,
  REMINDER_KIND,
  reminderIds,
  reminderKey,
  remindersSupported,
  toLocalNotifications,
} from '@/native/reminders'
import { buildReminderSpecs, focusList, REMINDER_HORIZON_DAYS, reminderBody, reminderChannel } from './reminderPlan'

/** The Android plugin sources (Vite glob, raw text): ids and request codes they hard-code. */
const NATIVE_SOURCES = import.meta.glob<string>('../../../android/app/src/main/java/**/*.java', {
  query: '?raw',
  import: 'default',
  eager: true,
})

// Local wall-clock times in a zone with DST (restored after the file).
const env = (globalThis as unknown as { process: { env: Record<string, string | undefined> } }).process.env
const originalTZ = env.TZ
env.TZ = 'Asia/Jerusalem'
afterAll(() => {
  if (originalTZ === undefined) delete env.TZ
  else env.TZ = originalTZ
})

const at = (y: number, m: number, d: number, h = 10, min = 0) => new Date(y, m - 1, d, h, min).getTime()

function program(days: (string | null)[], reminder?: { enabled: boolean; time: string }, mode: 'weekdays' | 'rotation' = 'weekdays'): Program {
  const schedule: ProgramSchedule = mode === 'rotation' ? { mode } : { mode, days: days as WeekdayPlan, reminder }
  return {
    id: 'p',
    name: 'P',
    createdAt: 0,
    updatedAt: 0,
    schedule,
    workouts: [
      { id: 'a', name: 'A', focus: 'חזה · יד אחורית · כתפיים', exercises: [] },
      { id: 'b', name: 'B', focus: 'גב · יד קדמית', exercises: [] },
      { id: 'push', name: 'Push day', exercises: [] },
    ],
  }
}

const ON = { enabled: true, time: '18:30' }
// Sun A, Mon B, Wed A, Thu B.
const AB4 = ['a', 'b', null, 'a', 'b', null, null]
// Sunday 6 Dec 2026, 10:00.
const SUN = at(2026, 12, 6)

describe('buildReminderSpecs', () => {
  it('one reminder per training day for 4 weeks, at the local time, naming the workout', () => {
    const specs = buildReminderSpecs({ program: program(AB4, ON), locale: 'he', now: SUN })
    expect(specs).toHaveLength(16)
    expect(specs[0]).toEqual({
      dayOffset: 0,
      at: at(2026, 12, 6, 18, 30),
      day: '2026-12-06',
      weekday: 0,
      workoutId: 'a',
      title: 'יום אימון',
      body: 'היום: אימון A · חזה, יד אחורית, כתפיים',
    })
    expect(specs.slice(0, 5).map((s) => [s.day, s.workoutId])).toEqual([
      ['2026-12-06', 'a'],
      ['2026-12-07', 'b'],
      ['2026-12-09', 'a'],
      ['2026-12-10', 'b'],
      ['2026-12-13', 'a'],
    ])
    expect(specs.every((s) => s.dayOffset < REMINDER_HORIZON_DAYS)).toBe(true)
    for (const s of specs) {
      const d = new Date(s.at)
      expect([d.getHours(), d.getMinutes()]).toEqual([18, 30])
    }
  })

  it('English text', () => {
    const [first] = buildReminderSpecs({ program: program(AB4, ON), locale: 'en', now: SUN })
    expect(first.title).toBe('Training day')
    expect(first.body).toBe('Today: Workout A · חזה, יד אחורית, כתפיים')
  })

  it('nothing when off, in rotation, without a program or without training days', () => {
    expect(buildReminderSpecs({ program: program(AB4, { enabled: false, time: '18:30' }), locale: 'he', now: SUN })).toEqual([])
    expect(buildReminderSpecs({ program: program(AB4), locale: 'he', now: SUN })).toEqual([])
    expect(buildReminderSpecs({ program: program(AB4, ON, 'rotation'), locale: 'he', now: SUN })).toEqual([])
    expect(buildReminderSpecs({ program: null, locale: 'he', now: SUN })).toEqual([])
    expect(buildReminderSpecs({ program: program([null, null, null, null, null, null, null], ON), locale: 'he', now: SUN })).toEqual([])
  })

  it('skips today once its time has passed, or when today’s workout is done or running', () => {
    expect(buildReminderSpecs({ program: program(AB4, ON), locale: 'he', now: at(2026, 12, 6, 18, 30) })[0].day).toBe('2026-12-07')
    expect(buildReminderSpecs({ program: program(AB4, ON), locale: 'he', now: at(2026, 12, 6, 18, 29) + 45_000 })[0].day).toBe('2026-12-07')
    expect(buildReminderSpecs({ program: program(AB4, ON), locale: 'he', now: SUN, skipToday: true })[0].day).toBe('2026-12-07')
  })

  it('a deleted workout is a rest day: no reminder', () => {
    const specs = buildReminderSpecs({ program: program(['gone', 'b', null, null, null, null, null], ON), locale: 'he', now: SUN })
    expect(specs.map((s) => s.weekday)).toEqual([1, 1, 1, 1])
  })

  it('keeps the wall-clock time across DST (Israel, 27 March and 25 October 2026)', () => {
    const fri = program([null, null, null, null, null, 'a', null], { enabled: true, time: '07:00' })
    // From Thursday 19 March: Friday 20 (UTC+2), then 27 (UTC+3, after the 02:00 jump) …
    const spring = buildReminderSpecs({ program: fri, locale: 'he', now: at(2026, 3, 19, 12) })
    expect(spring.map((s) => s.day)).toEqual(['2026-03-20', '2026-03-27', '2026-04-03', '2026-04-10'])
    expect(spring.map((s) => new Date(s.at).getHours())).toEqual([7, 7, 7, 7])
    // 7 calendar days, 167 hours.
    expect(spring[1].at - spring[0].at).toBe(7 * 864e5 - 3600_000)
    expect(new Date(spring[1].at).getTimezoneOffset()).toBe(-180)
    // Sunday 18 October (UTC+3) → 25 October (UTC+2, the day clocks fall back): 169 hours.
    const sun = program(['a', null, null, null, null, null, null], { enabled: true, time: '07:00' })
    const autumn = buildReminderSpecs({ program: sun, locale: 'he', now: at(2026, 10, 15, 12) })
    expect(autumn.map((s) => s.day)).toEqual(['2026-10-18', '2026-10-25', '2026-11-01', '2026-11-08'])
    expect(autumn.map((s) => new Date(s.at).getHours())).toEqual([7, 7, 7, 7])
    expect(autumn[1].at - autumn[0].at).toBe(7 * 864e5 + 3600_000)
  })

  it('a long workout name, and a long focus cut at a word', () => {
    expect(reminderBody({ name: 'Push day' }, 'he')).toBe('היום: Push day')
    const long = reminderBody({ name: 'A', focus: 'חזה · יד אחורית · כתפיים · בטן · גב תחתון · ישבן · ארבע ראשי · מסטולים · שוקיים · אמות' }, 'he')
    expect(long.length).toBeLessThanOrEqual(90)
    expect(long.endsWith('…')).toBe(true)
    expect(long).not.toMatch(/[,\s]…$/u)
    expect(long.startsWith('היום: אימון A · חזה, יד אחורית')).toBe(true)
  })

  it('focus lines become a comma list', () => {
    expect(focusList('Chest · Triceps · Shoulders')).toBe('Chest, Triceps, Shoulders')
    expect(focusList('  ')).toBe('')
    expect(focusList(undefined)).toBe('')
  })

  it('channel name follows the language', () => {
    expect(reminderChannel('he').name).toBe('תזכורות אימון')
    expect(reminderChannel('en').name).toBe('Workout reminders')
  })
})

describe('toLocalNotifications (native mapping)', () => {
  const specs = buildReminderSpecs({ program: program(AB4, ON), locale: 'he', now: SUN })

  it('ids in the reserved block, own channel, one-shot at the local time, tap payload', () => {
    const list = toLocalNotifications(specs, { exact: true })
    expect(list).toHaveLength(specs.length)
    expect(list[0]).toEqual({
      id: REMINDER_ID_BASE,
      title: 'יום אימון',
      body: 'היום: אימון A · חזה, יד אחורית, כתפיים',
      channelId: REMINDER_CHANNEL_ID,
      schedule: { at: new Date(at(2026, 12, 6, 18, 30)), allowWhileIdle: true },
      isExactNotification: true,
      autoCancel: true,
      extra: { kind: REMINDER_KIND, day: '2026-12-06', workoutId: 'a' },
    })
    expect(list.map((n) => n.id)).toEqual(specs.map((s) => REMINDER_ID_BASE + s.dayOffset))
    expect(new Set(list.map((n) => n.id)).size).toBe(list.length)
    expect(list.every((n) => isReminderId(n.id))).toBe(true)
    expect(toLocalNotifications(specs, { exact: false })[0].isExactNotification).toBe(false)
  })

  it('the id block covers the horizon and stays clear of the native notification ids and request codes', () => {
    const ids = reminderIds()
    expect(ids).toHaveLength(REMINDER_ID_COUNT)
    expect(REMINDER_ID_COUNT).toBeGreaterThanOrEqual(REMINDER_HORIZON_DAYS)
    expect(Math.min(...ids)).toBe(7600)
    expect(Math.max(...ids)).toBe(7631)
    // Known constants: rest timer ids and request codes, iOS rest timer, workout session
    // (ongoing notification 7401, request codes 7420–7430).
    for (const taken of [7301, 7302, 7310, 7311, 7312, 7313, 7314, 7315, 7316, 7401, 7420, 7428, 7429, 7430]) {
      expect(isReminderId(taken)).toBe(false)
    }
    // And whatever the Android sources use now: every 7xxx literal in the plugin's Java files
    // (a notification id with notify(id) would replace a reminder, and a request code would
    // share the reminder tap's PendingIntent).
    const java = Object.entries(NATIVE_SOURCES)
    expect(java.some(([path]) => path.endsWith('RestTimerNotifications.java'))).toBe(true)
    const nativeNumbers = java.flatMap(([path, text]) => [...text.matchAll(/\b7\d{3}\b/g)].map((m) => [path.split('/').pop(), Number(m[0])] as const))
    expect(nativeNumbers.length).toBeGreaterThan(0)
    expect(nativeNumbers.filter(([, n]) => isReminderId(n))).toEqual([])
  })

  it('same content, same key: an unchanged schedule is not rescheduled', () => {
    const again = buildReminderSpecs({ program: program(AB4, ON), locale: 'he', now: SUN + 60_000 })
    expect(reminderKey(toLocalNotifications(again, { exact: true }))).toBe(reminderKey(toLocalNotifications(specs, { exact: true })))
    const changed = buildReminderSpecs({ program: program(AB4, { enabled: true, time: '19:00' }), locale: 'he', now: SUN })
    expect(reminderKey(toLocalNotifications(changed, { exact: true }))).not.toBe(reminderKey(toLocalNotifications(specs, { exact: true })))
  })

  it('web / tests: not supported (no-op)', () => {
    expect(remindersSupported()).toBe(false)
  })
})
