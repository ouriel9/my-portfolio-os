/**
 * ICU/CLDR plural categories (Intl.PluralRules), for count words next to numbers:
 * "1 rep" / "2 reps", "+1 חזרה" / "+2 חזרות". Hebrew's "two" category takes the plural
 * form for these words.
 */
import type { Locale } from '@/core/types'

const rules = new Map<Locale, Intl.PluralRules>()

export function pluralCategory(locale: Locale, n: number): Intl.LDMLPluralRule {
  let r = rules.get(locale)
  if (!r) rules.set(locale, (r = new Intl.PluralRules(locale === 'he' ? 'he-IL' : 'en-GB')))
  return r.select(Math.abs(n))
}

/** `one` when the count is singular in `locale`, else `other`. */
export const plural = (locale: Locale, n: number, one: string, other: string) => (pluralCategory(locale, n) === 'one' ? one : other)
