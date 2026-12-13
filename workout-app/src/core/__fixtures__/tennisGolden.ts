/**
 * The golden tennis match for tests (tennis on the watch, design §3.6 case 20), from the one
 * fixture every side reads: garmin/tools/fixtures/tennis-golden.json. The watch's engine tests
 * replay its log, the watch harness (garmin/tools/tennis-run.test.mjs) plays it key by key and
 * must send `summary` exactly, and JUnit (WorkoutWatchTennisTest) parses that summary.
 */
import type { TennisSetRow } from '../types'
import shared from '../../../garmin/tools/fixtures/tennis-golden.json?raw'

export interface TennisGolden {
  fmt: number[]
  log: number[]
  sets: TennisSetRow[]
  points?: [number, number]
  score: string
  summary: Record<string, unknown> & { m: string; v: number; a: number; b: number; pl: number[]; pn: number; g: TennisSetRow[]; pw: [number, number] }
}

/** The fixture as parsed JSON (a fresh copy each call, so a test may change it). */
export function tennisGolden(): TennisGolden {
  return JSON.parse(shared) as TennisGolden
}

export async function loadTennisGolden(): Promise<TennisGolden> {
  return tennisGolden()
}
