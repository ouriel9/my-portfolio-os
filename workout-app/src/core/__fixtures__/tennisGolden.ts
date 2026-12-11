/**
 * The golden tennis match for tests (tennis on the watch, design §3.6 case 20): the watch engine's
 * shared fixture when this tree has it (garmin/tools/fixtures/tennis-golden.json), else the phone's
 * own copy of the same shape next to this file. Read through `import.meta.glob`, so a missing shared
 * file is simply no match, in any test environment.
 */
import type { TennisSetRow } from '../types'

export interface TennisGolden {
  fmt: number[]
  log: number[]
  sets: TennisSetRow[]
  points?: [number, number]
  score: string
  summary: Record<string, unknown> & { m: string; v: number; a: number; b: number; pl: number[]; pn: number; g: TennisSetRow[]; pw: [number, number] }
}

const SHARED = import.meta.glob<string>('../../../garmin/tools/fixtures/tennis-golden.json', { eager: true, query: '?raw', import: 'default' })
const OWN = import.meta.glob<string>('./tennis-golden.json', { eager: true, query: '?raw', import: 'default' })

/** The fixture as parsed JSON (a fresh copy each call, so a test may change it). */
export function tennisGolden(): TennisGolden {
  const text = Object.values(SHARED)[0] ?? Object.values(OWN)[0]
  return JSON.parse(text) as TennisGolden
}

export async function loadTennisGolden(): Promise<TennisGolden> {
  return tennisGolden()
}
