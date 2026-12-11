/** Local calendar helpers. Days are 'YYYY-MM-DD' in the device time zone. */

const pad = (n: number) => String(n).padStart(2, '0')

export function dayKey(t: number | Date = Date.now()): string {
  const d = typeof t === 'number' ? new Date(t) : t
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`
}

export function parseDayKey(key: string): Date {
  const [y, m, d] = key.split('-').map(Number)
  return new Date(y, m - 1, d)
}

export function startOfDay(t: number): number {
  const d = new Date(t)
  d.setHours(0, 0, 0, 0)
  return d.getTime()
}

/** Start (local midnight) of the week containing `t`. weekStartsOn: 0 = Sunday. */
export function startOfWeek(t: number, weekStartsOn: 0 | 1 = 0): number {
  const d = new Date(startOfDay(t))
  const diff = (d.getDay() - weekStartsOn + 7) % 7
  d.setDate(d.getDate() - diff)
  return d.getTime()
}

/**
 * Calendar days from `from` to `to` in the device time zone (yesterday 23:00 → today 01:00 is 1),
 * the count date labels use. Every "N days since" in the app uses this one rule.
 */
export function calendarDaysBetween(from: number, to: number = Date.now()): number {
  return Math.round((startOfDay(to) - startOfDay(from)) / 864e5)
}

export function addDays(t: number, days: number): number {
  const d = new Date(t)
  d.setDate(d.getDate() + days)
  return d.getTime()
}

/** "1:05", "12:40", "1:02:03" — for timers and durations. */
export function formatClock(totalSeconds: number): string {
  const s = Math.max(0, Math.round(totalSeconds))
  const h = Math.floor(s / 3600)
  const m = Math.floor((s % 3600) / 60)
  const sec = s % 60
  return h > 0 ? `${h}:${pad(m)}:${pad(sec)}` : `${m}:${pad(sec)}`
}

/** Consecutive-week streak: number of weeks (ending this or last week) with ≥1 session. */
export function weekStreak(sessionStarts: number[], now = Date.now(), weekStartsOn: 0 | 1 = 0): number {
  if (!sessionStarts.length) return 0
  const weeks = new Set(sessionStarts.map((t) => startOfWeek(t, weekStartsOn)))
  let cursor = startOfWeek(now, weekStartsOn)
  // A streak is still alive if this week has no session yet but last week did.
  if (!weeks.has(cursor)) cursor = addDays(cursor, -7)
  let n = 0
  while (weeks.has(cursor)) {
    n++
    cursor = addDays(cursor, -7)
  }
  return n
}
