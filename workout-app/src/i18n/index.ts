/**
 * Tiny, typed i18n.
 *
 * Each feature owns its strings in a co-located file:
 *
 *   export const strings = defineStrings({
 *     en: { start: 'Start workout', sets: (n: number) => `${n} sets` },
 *     he: { start: 'התחל אימון',   sets: (n: number) => `${n} סטים` },
 *     fr: { start: 'Commencer la séance', sets: (n: number) => `${n} série${n < 2 ? '' : 's'}` },
 *   })
 *   const t = useStrings(strings);  t.start;  t.sets(4)
 *
 * `he` and `fr` must have exactly the same keys/shape as `en` (enforced by the type), so a missing
 * French key fails tsc (3.2, D74). Numbers are always rendered with Western digits; French uses a
 * decimal comma and a narrow no-break space between thousands (`formatNumber`, core/units).
 */
import { useSyncExternalStore } from 'react'
import type { Locale, LocalizedList, LocalizedText } from '@/core/types'
import { setNumberLocale } from '@/core/units'

type Shape<T> = { [K in keyof T]: T[K] extends (...a: infer A) => string ? (...a: A) => string : T[K] extends string ? string : Shape<T[K]> }

export function defineStrings<T extends Record<string, unknown>>(dict: { en: T; he: Shape<T>; fr: Shape<T> }) {
  return dict as { en: Shape<T>; he: Shape<T>; fr: Shape<T> }
}

/** Every UI language, in the order the language pickers list them (D74). */
export const LOCALES: readonly Locale[] = ['he', 'en', 'fr']

/** Each language's name in itself, as every picker shows it. */
export const LANGUAGE_NAMES: Readonly<Record<Locale, string>> = { he: 'עברית', en: 'English', fr: 'Français' }

export const isLocale = (v: unknown): v is Locale => v === 'he' || v === 'en' || v === 'fr'

/* ── locale store (sync, so the very first paint is in the right language/direction) ── */

const KEY = 'forma.locale'
/** Written by every settings change (app/settings.ts): its presence marks an install from before 3.2. */
const MIRROR_KEY = 'forma.settings.mirror'
let current: Locale = readInitial()
setNumberLocale(current)
const listeners = new Set<() => void>()

/**
 * The language of the first paint (D74). A stored choice wins. A fresh install opens in Hebrew,
 * whatever the phone's language. An install from before 3.2 that never stored a choice keeps the
 * language it had (the phone's: Hebrew for a Hebrew phone, else English); the database's
 * `settings.locale` then confirms it at start-up (main.tsx, bootstrap).
 */
function readInitial(): Locale {
  try {
    const v = localStorage.getItem(KEY)
    if (isLocale(v)) return v
    if (localStorage.getItem(MIRROR_KEY) != null && typeof navigator !== 'undefined') {
      const langs = navigator.languages ?? [navigator.language]
      return langs.some((l) => l?.toLowerCase().startsWith('he') || l?.toLowerCase().startsWith('iw')) ? 'he' : 'en'
    }
  } catch {
    /* storage unavailable */
  }
  return 'he'
}

export function getLocale(): Locale {
  return current
}

export function setLocale(l: Locale) {
  if (!isLocale(l) || l === current) return
  current = l
  setNumberLocale(l)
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
  document.documentElement.dir = dirOf(l)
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

export function useStrings<T>(dict: Readonly<Record<Locale, T>>): T {
  return dict[useLocale()]
}

/**
 * A LocalizedText in `l`, else the first language that has it: English, then Hebrew, then French.
 * Bundled content always has `l`; the fallback is for stored records from older builds (a custom
 * exercise named only in Hebrew, a label without `fr`).
 */
export function pickText(t: Partial<LocalizedText> | undefined, l: Locale): string {
  if (!t) return ''
  return t[l] || t.en || t.he || t.fr || ''
}

export function pickList(t: Partial<LocalizedList> | undefined, l: Locale): string[] {
  if (!t) return []
  for (const k of [l, 'en', 'he', 'fr'] as const) if (t[k]?.length) return t[k]!
  return []
}

/** Pick the current language from a LocalizedText / LocalizedList. */
export function useL() {
  const l = useLocale()
  return {
    locale: l,
    text: (t: Partial<LocalizedText> | undefined) => pickText(t, l),
    list: (t: Partial<LocalizedList> | undefined) => pickList(t, l),
  }
}

/** ": " as the language writes it: French puts a no-break space before the colon ("Siège : 4"). */
export const colonOf = (l: Locale) => (l === 'fr' ? ' : ' : ': ')

export const isRTL = (l: Locale) => l === 'he'
export const dirOf = (l: Locale): 'rtl' | 'ltr' => (l === 'he' ? 'rtl' : 'ltr')

/* ── formatting ── */

/**
 * The Intl locale of each UI language: Israeli Hebrew, British English (24 h clock, day-month
 * dates) and French. Every Intl formatter goes through this, never a literal.
 */
export const INTL_LOCALE: Readonly<Record<Locale, string>> = { he: 'he-IL', en: 'en-GB', fr: 'fr-FR' }

export function fmtDate(t: number, l: Locale, opts: Intl.DateTimeFormatOptions = { day: 'numeric', month: 'short' }) {
  return new Intl.DateTimeFormat(INTL_LOCALE[l], opts).format(t)
}

/** "December 2026" / "Décembre 2026" / "דצמבר 2026": a heading, so French gets its capital too. */
export function fmtMonthYear(t: number, l: Locale) {
  const s = fmtDate(t, l, { month: 'long', year: 'numeric' })
  return s.charAt(0).toLocaleUpperCase(INTL_LOCALE[l]) + s.slice(1)
}

/** A number for display: Western digits, the language's decimal and thousands marks ("4,5" / "4 240" in French). */
export function fmtNumber(n: number, l: Locale, maxFrac = 1) {
  return new Intl.NumberFormat(l === 'en' ? 'en-US' : INTL_LOCALE[l], { maximumFractionDigits: maxFrac }).format(n)
}

/** "3 days ago" / "לפני 3 ימים" / "il y a 3 jours" style relative day. */
export function fmtRelativeDays(t: number, l: Locale, now = Date.now()) {
  const day = 864e5
  const a = new Date(t)
  a.setHours(0, 0, 0, 0)
  const b = new Date(now)
  b.setHours(0, 0, 0, 0)
  const diff = Math.round((a.getTime() - b.getTime()) / day)
  return new Intl.RelativeTimeFormat(l, { numeric: 'auto' }).format(diff, 'day')
}
