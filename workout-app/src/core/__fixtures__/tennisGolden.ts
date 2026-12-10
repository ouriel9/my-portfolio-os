/**
 * The golden tennis match for tests (tennis on the watch, design §3.6 case 20): the watch engine's
 * shared fixture when this tree has it (garmin/tools/fixtures/tennis-golden.json), else the phone's
 * own copy of the same shape next to this file. Node only (vitest).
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

interface Fs {
  existsSync(path: string): boolean
  readFileSync(path: string, enc: 'utf8'): string
}

// The base is a variable so Vite does not rewrite this `new URL` into an asset URL.
const HERE = import.meta.url
const at = (rel: string) => decodeURIComponent(new URL(rel, HERE).pathname)

export async function loadTennisGolden(): Promise<TennisGolden> {
  const fs = (await import(/* @vite-ignore */ 'node:fs' as string)) as Fs
  const shared = at('../../../garmin/tools/fixtures/tennis-golden.json')
  const own = at('./tennis-golden.json')
  return JSON.parse(fs.readFileSync(fs.existsSync(shared) ? shared : own, 'utf8')) as TennisGolden
}
