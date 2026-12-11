/**
 * v3 (b, phase 2a): FIT activity files as import candidates (V3-SPEC §7.6). Each `session` message is
 * one candidate (a multisport file has several), keyed `fit:<hash>:<start>` where the hash is the
 * file's FNV-1a and the start is the session's start in seconds, so the same file imported twice is
 * skipped by rule 1 and a re-export of the same activity is caught by rule 3 (`@/core/importDedupe`).
 * Pure: no Dexie, no DOM.
 */
import { heartRateSummary, mapFitSport, resampleHeartRate, type ImportCandidate } from '../importMap'
import { fitTennis, type FitTennis } from '../tennisScore'
import type { SessionMetrics } from '../types'
import { FIT_FILE_ACTIVITY, readFitActivity, type FitActivity, type FitSessionSummary } from './activity'
import { FitError } from './decode'

/** Why a file gave no candidate. */
export type FitFileProblem = 'not-fit' | 'damaged' | 'not-activity' | 'empty'

export interface FitFileResult {
  name: string
  candidates: ImportCandidate[]
  problem?: FitFileProblem
  /** The file decoded, but its end was missing or its checksum was wrong (what was there is used). */
  partial?: boolean
}

/** FNV-1a (32 bit) of the bytes, as 8 hex digits. */
export function fnv1a(bytes: Uint8Array): string {
  let h = 0x811c9dc5
  for (let i = 0; i < bytes.length; i++) {
    h ^= bytes[i]
    h = Math.imul(h, 0x01000193) >>> 0
  }
  return h.toString(16).padStart(8, '0')
}

/** A session needs at least this much time to be imported (a stray start / stop on the watch). */
export const MIN_FIT_SESSION_SEC = 60

const pos = (v: number | undefined): v is number => v != null && Number.isFinite(v) && v > 0

/**
 * Tennis on the watch (design §5.6): a session with Spotter's match fields, with the tennis laps
 * inside it (one per set). Null for any other session.
 */
function sessionTennis(act: FitActivity, s: FitSessionSummary): FitTennis | null {
  const t = s.spotter?.tennis
  if (!t || t.matchId == null) return null
  const laps = act.laps.filter((l) => l.spotter?.tennis && l.start >= s.start - 1000 && l.start <= s.end + 1000).map((l) => l.spotter!.tennis!)
  return fitTennis(t, laps)
}

function sessionCandidate(act: FitActivity, s: FitSessionSummary, hash: string): ImportCandidate {
  const tennis = sessionTennis(act, s)
  // A match the watch recorded as a generic activity (SPORT_TENNIS refused) is still tennis.
  const mapped = tennis ? { kind: 'activity' as const, type: 'tennis' as const } : mapFitSport(s.sport, s.subSport)
  const samples = act.records.filter((r) => r.hr != null && r.t >= s.start - 1000 && r.t <= s.end + 1000).map((r) => ({ t: r.t, bpm: r.hr! }))
  const hr = resampleHeartRate(samples, s.start, s.end)
  const sum = hr ? heartRateSummary(hr.bpm) : null
  const metrics: SessionMetrics = { source: 'fit' }
  if (pos(s.kcal)) metrics.kcalTotal = Math.round(s.kcal)
  const hrAvg = pos(s.hrAvg) ? Math.round(s.hrAvg) : sum?.avg
  const hrMax = pos(s.hrMax) ? Math.round(s.hrMax) : sum?.max
  if (hrAvg) metrics.hrAvg = hrAvg
  if (hrMax) metrics.hrMax = hrMax
  const distanceM = pos(s.distanceM) ? Math.round(s.distanceM) : undefined
  if (distanceM != null) metrics.distanceM = distanceM
  const title = s.profileName?.trim()
  return {
    key: `fit:${hash}:${Math.round(s.start / 1000)}`,
    source: 'fit',
    kind: mapped.kind,
    type: mapped.type,
    ...(mapped.label ? { label: mapped.label } : {}),
    ...(mapped.variant ? { variant: mapped.variant } : {}),
    startedAt: s.start,
    endedAt: s.end,
    durationSec: Math.round(pos(s.timerSec) ? s.timerSec : s.elapsedSec),
    ...(distanceM != null ? { distanceM } : {}),
    ...(pos(s.ascentM) ? { elevationGainM: Math.round(s.ascentM) } : {}),
    ...(pos(s.jumps) ? { jumps: Math.round(s.jumps) } : {}),
    metrics,
    ...(hr ? { hr } : {}),
    ...(act.spotter ? { own: true } : {}),
    ...(tennis ? { tennis } : {}),
    origin: `fit ${s.sport}/${s.subSport}`,
    ...(title ? { title } : {}),
  }
}

/**
 * A file cut short before its session message (a watch that lost power) still has its records: they
 * become one generic workout (the lifter picks the type) when they span at least a minute.
 */
function recordsOnlyCandidate(act: FitActivity, hash: string): ImportCandidate | null {
  if (act.records.length < 2) return null
  const start = act.records[0].t
  const end = act.records[act.records.length - 1].t
  if ((end - start) / 1000 < MIN_FIT_SESSION_SEC) return null
  return sessionCandidate(
    act,
    { start, end, elapsedSec: (end - start) / 1000, timerSec: (end - start) / 1000, sport: 0, subSport: 0 },
    hash,
  )
}

/** Every candidate in one FIT file. Never throws: a problem is reported in the result. */
export function candidatesFromFit(name: string, bytes: Uint8Array): FitFileResult {
  let act: FitActivity
  try {
    act = readFitActivity(bytes)
  } catch (e) {
    return { name, candidates: [], problem: e instanceof FitError ? e.code : 'damaged' }
  }
  if (act.fileType != null && act.fileType !== FIT_FILE_ACTIVITY) return { name, candidates: [], problem: 'not-activity' }
  const hash = fnv1a(bytes)
  const partial = act.truncated || !act.crcOk
  const sessions = act.sessions.filter((s) => s.end - s.start >= MIN_FIT_SESSION_SEC * 1000)
  const candidates = sessions.map((s) => sessionCandidate(act, s, hash))
  if (!candidates.length && !act.sessions.length) {
    const c = recordsOnlyCandidate(act, hash)
    if (c) candidates.push(c)
  }
  return { name, candidates, ...(candidates.length ? {} : { problem: 'empty' as const }), ...(partial ? { partial: true } : {}) }
}
