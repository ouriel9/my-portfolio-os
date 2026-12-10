/**
 * Live data of the Stretching screens: the routine rows (seeded on the first open), this week's
 * seconds per target, the tight marks and the week of the practice (progression offers).
 */
import { useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useActiveProgram } from '@/app/hooks'
import { useSettings } from '@/app/settings'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { startOfWeek } from '@/core/dates'
import { db } from '@/core/db'
import { isStretch } from '@/core/kinds'
import type { StretchRoutine } from '@/core/types'
import { useLocale } from '@/i18n'
import { dominantSide } from './lib/expand'
import { getTightMarks, progressionOffers, stretchWeek, type ProgressionOffer, type TightMarks } from './lib/progression'
import { seedRoutines } from './lib/seed'
import { weeklyTotals, type WeeklyTotals } from './lib/weekly'

/** The routine rows, oldest first; adds the bundled routines that are missing first, so a link straight to one works. */
export function useRoutines(): StretchRoutine[] | undefined {
  const program = useActiveProgram()
  const { stretchSleeper } = useSettings()
  const [ready, setReady] = useState(false)
  const rows = useLiveQuery(async () => (await db.routines.toArray()).sort((a, b) => a.createdAt - b.createdAt), [])
  useEffect(() => {
    if (program === undefined) return
    let alive = true
    // Idempotent and transactional (lib/seed): safe when two screens mount at once. No sleeper flag:
    // `stretchSleeper` here is the default (off) until the settings load, so the seed reads the
    // stored one itself; the dependency only re-runs the seed when it changes.
    void seedRoutines({ program })
      .catch(() => undefined)
      .finally(() => alive && setReady(true))
    return () => {
      alive = false
    }
  }, [program, stretchSleeper])
  return ready ? rows : undefined
}

export interface StretchWeek {
  totals: WeeklyTotals
  /** Start of the first finished stretch session, null before any. */
  firstAt: number | null
  /** 1-based week of the practice (0 before the first session). */
  week: number
  marks: TightMarks
  /** Seconds stretched this week, over every target. */
  anySec: number
}

/** This week's totals (the settings' week start and dominant hand) and the progression inputs. */
export function useStretchWeek(now: number): StretchWeek | undefined {
  const { weekStartsOn, dominantHand } = useSettings()
  const locale = useLocale()
  const from = startOfWeek(now, weekStartFor(locale, weekStartsOn))
  const data = useLiveQuery(async () => {
    const stretch = (await db.sessions.filter((s) => isStretch(s) && s.endedAt != null).toArray()).sort((a, b) => a.startedAt - b.startedAt)
    const inWeek = stretch.filter((s) => s.startedAt >= from)
    const ids = inWeek.map((s) => s.id)
    const sets = ids.length ? await db.sets.where('sessionId').anyOf(ids).toArray() : []
    return { stretch, sets, marks: await getTightMarks() }
  }, [from])
  return useMemo(() => {
    if (!data) return undefined
    const totals = weeklyTotals(data.stretch, data.sets, { from, to: from + 7 * 864e5 }, dominantSide(dominantHand))
    const firstAt = data.stretch[0]?.startedAt ?? null
    const anySec = Object.values(totals).reduce((a, t) => a + t.left + t.right, 0)
    return {
      totals,
      firstAt,
      week: stretchWeek(firstAt, now),
      marks: data.marks,
      anySec,
    }
  }, [data, from, dominantHand, now])
}

/** The progression offers of the current week (weeks 3 to 6, only on areas marked tight). */
export function useProgressionOffers(rows: readonly StretchRoutine[] | undefined, week: StretchWeek | undefined, now: number): ProgressionOffer[] {
  return useMemo(() => (rows && week ? progressionOffers(rows, week.marks, week.week, now) : []), [rows, week, now])
}
