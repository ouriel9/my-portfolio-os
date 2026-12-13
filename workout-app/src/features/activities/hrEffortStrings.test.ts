/**
 * D14 for the 3.1.0 effort strings: impersonal, gender-neutral Hebrew. The app is never the subject of a
 * verb under its own name (its gender would pick the verb form): "האפליקציה" is.
 */
import { describe, expect, it } from 'vitest'
import { hrEffortStrings } from './hrEffortStrings'

const texts = (v: unknown): string[] =>
  typeof v === 'string'
    ? [v]
    : typeof v === 'function'
      ? [String((v as (...a: unknown[]) => unknown)(1, false)), String((v as (...a: unknown[]) => unknown)(2, true))]
      : v && typeof v === 'object'
        ? Object.values(v).flatMap(texts)
        : []

describe('hrEffortStrings (D14)', () => {
  const he = texts(hrEffortStrings.he)
  it('never makes the app name the subject of a verb', () => {
    for (const s of he) expect(s, s).not.toMatch(/ספוטר\s+(מ|י|ת|נ)\S*/)
    expect(hrEffortStrings.he.setupIntro).toContain('האפליקציה מייבאת')
  })
  it('never addresses the reader in the second person', () => {
    for (const s of he) expect(s, s).not.toMatch(/(^|[\s(])(אתה|שלך|לך|תוכל|תצטרך)(?=[\s.,:;)]|$)/)
  })
})
