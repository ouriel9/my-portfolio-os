/**
 * Tiny, typed i18n.
 *
 * Each feature owns its strings in a co-located file:
 *
 *   export const strings = defineStrings({
 *     en: { start: 'Start workout', sets: (n: number) => `${n} sets` },
 *     he: { start: 'התחל אימון',   sets: (n: number) => `${n} סטים` },
 *   })
 *   const t = useStrings(strings);  t.start;  t.sets(4)
 *
 * `he` must have exactly the same keys/shape as `en` (enforced by the type).
 * Numbers are always rendered with Western digits (standard in Hebrew UIs).
 */
import { useSyncExternalStore } from 'react'
import type { Locale, LocalizedList, LocalizedText } from '@/core/types'

type Shape<T> = { [K in keyof T]: T[K] extends (...a: infer A) => string ? (...a: A) => string : T[K] extends string ? string : Shape<T[K]> }

export function defineStrings<T extends Record<string, unknown>>(dict: { en: T; he: Shape<T> }) {
  return dict as { en: Shape<T>; he: Shape<T> }
}

/* ── locale store (sync, so the very first paint is in the right language/direction) ── */

const KEY = 'forma.locale'
let current: Locale = readInitial()
const listeners = new Set<() => void>()

function readInitial(): Locale {
  try {
    const v = localStorage.getItem(KEY)
    if (v === 'he' || v === 'en') return v
  } catch {
    /* storage unavailable */
  }
  if (typeof navigator !== 'undefined') {
    const langs = navigator.languages ?? [navigator.language]
    if (langs.some((l) => l?.toLowerCase().startsWith('he') || l?.toLowerCase().startsWith('iw'))) return 'he'
    return 'en'
  }
  return 'he'
}

export function getLocale(): Locale {
  return current
}

export function setLocale(l: Locale) {
  if (l === current) return
  current = l
  try {
    localStorage.setItem(KEY, l)
  } catch {
    /* ignore */
  }
  applyDocumentLocale(l)
  listeners.forEach((fn) => fn())
}

export function applyDocumentLocale(l: Locale = current) {
  if (typeof document === 'undefined') return
  document.documentElement.lang = l
  document.documentElement.dir = l === 'he' ? 'rtl' : 'ltr'
}

/** Calls `cb` after every language change (also outside React, e.g. the native notification text). */
export function subscribeLocale(cb: () => void): () => void {
  listeners.add(cb)
  return () => {
    listeners.delete(cb)
  }
}

export function useLocale(): Locale {
  return useSyncExternalStore(subscribeLocale, () => current, () => current)
}

export function useStrings<T>(dict: { en: T; he: T }): T {
  return dict[useLocale()]
}

/** Pick the current language from a LocalizedText / LocalizedList. */
export function useL() {
  const l = useLocale()
  return {
    locale: l,
    text: (t: LocalizedText | undefined) => (t ? t[l] || t.en : ''),
    list: (t: LocalizedList | undefined) => (t ? (t[l]?.length ? t[l] : t.en) : []),
  }
}

export const isRTL = (l: Locale) => l === 'he'

/* ── formatting ── */

export function fmtDate(t: number, l: Locale, opts: Intl.DateTimeFormatOptions = { day: 'numeric', month: 'short' }) {
  return new Intl.DateTimeFormat(l === 'he' ? 'he-IL' : 'en-GB', opts).format(t)
}

export function fmtNumber(n: number, l: Locale, maxFrac = 1) {
  return new Intl.NumberFormat(l === 'he' ? 'he-IL' : 'en-US', { maximumFractionDigits: maxFrac }).format(n)
}

/** "3 days ago" / "לפני 3 ימים" style relative day. */
export function fmtRelativeDays(t: number, l: Locale, now = Date.now()) {
  const day = 864e5
  const a = new Date(t)
  a.setHours(0, 0, 0, 0)
  const b = new Date(now)
  b.setHours(0, 0, 0, 0)
  const diff = Math.round((a.getTime() - b.getTime()) / day)
  return new Intl.RelativeTimeFormat(l === 'he' ? 'he' : 'en', { numeric: 'auto' }).format(diff, 'day')
}
