import type { Session, Settings } from '@/core/types'

/**
 * v3 (Garmin 2b, V3 row 19): how the watch's recording of a workout ended, for the summary and the
 * History heart-rate card. `null` = nothing to say (no watch, or the recording is still open).
 *  - saved: every segment is in Garmin Connect; parts (n): the watch restarted its recording, so
 *    the workout is n activities there;
 *  - failed: a segment failed or was discarded on the watch;
 *  - notRecorded: the watch was with the workout and recording was wanted, but nothing was recorded.
 */
export type RecordingOutcome = { kind: 'saved' } | { kind: 'parts'; n: number } | { kind: 'failed' } | { kind: 'notRecorded' }

export function recordingOutcome(session: Pick<Session, 'metrics'>, settings: Pick<Settings, 'garminRecord'>): RecordingOutcome | null {
  const m = session.metrics
  if (!m || m.source !== 'watch') return null
  const g = m.garmin
  if (!g) return settings.garminRecord ? { kind: 'notRecorded' } : null
  const states = (g.parts ?? []).map((p) => p.st).filter((x): x is NonNullable<typeof x> => x != null)
  if (g.saved === true) return g.segments > 1 ? { kind: 'parts', n: g.segments } : { kind: 'saved' }
  if (g.saved === false) return { kind: 'failed' }
  // saved === null: no state yet, or a segment still open (the watch may still send its "saved").
  if (!states.length && g.segments === 0 && !g.recorded) return settings.garminRecord ? { kind: 'notRecorded' } : null
  return null
}
