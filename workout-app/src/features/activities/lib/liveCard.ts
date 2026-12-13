/**
 * The live activity's notification card (V3-WORKOUT-UX §4.16; docs/V3-CONTRACTS.md §10.4). Dexie
 * is the source of truth: `liveCardArgs` turns the live activity and its pauses into what native
 * caches (`src/native/liveActivity.ts`), and `applyLiveCommands` applies the Pause / Resume presses
 * made on the card, each at the moment it was pressed. Pure apart from the Dexie writes.
 */
import { getActivity, getLiveState, isPaused, pauseActivity, resumeActivity, type LiveActivityState } from '@/core/activities'
import { db, type FormaDB } from '@/core/db'
import type { Activity, Locale, NotificationStyle } from '@/core/types'
import type { LiveActivityArgs, LiveActivityCommand } from '@/native/liveActivity'
import { liveCheckAt } from './live'
import { activityChoiceNames, activityTitle } from './stats'

/** The card's glyph key (`ic_stat_act_*`); an unknown type draws the generic one. */
export function cardType(type: string): string {
  if (type === 'jump-rope') return 'jumprope'
  return type === 'run' || type === 'treadmill' || type === 'tennis' ? type : 'other'
}

/** Paused time before the open pause (ms), and the open pause's start. */
export function pausedParts(state: LiveActivityState | undefined): { pausedMs: number; pausedAt: number | null } {
  const pauses = state?.pauses ?? []
  let pausedMs = 0
  for (const p of pauses) if (p.to != null && p.to > p.from) pausedMs += p.to - p.from
  return { pausedMs, pausedAt: isPaused(state) ? pauses[pauses.length - 1].from : null }
}

/** What the card shows: "טניס · זוגות", the start, the pauses and the "Still going?" time. */
export function liveCardArgs(
  a: Activity,
  state: LiveActivityState | undefined,
  history: ReadonlyArray<Pick<Activity, 'type' | 'startedAt' | 'endedAt' | 'durationSec'>>,
  locale: Locale,
  notificationStyle?: NotificationStyle,
): LiveActivityArgs {
  const label = [activityTitle(a, locale).name, ...activityChoiceNames(a, locale)].join(' · ')
  return {
    sid: a.id,
    type: cardType(a.type),
    label,
    startedAt: a.startedAt,
    ...pausedParts(state),
    checkAt: liveCheckAt(a, history.filter((x) => x.endedAt != null)),
    locale,
    ...(notificationStyle ? { notificationStyle } : {}),
  }
}

/**
 * The card's presses, oldest first, each at its own time: a pause or resume of an activity that is
 * no longer live, or a repeat of the current state, changes nothing. A press dated before the
 * activity started (a clock change) counts from the start; a resume never ends a pause before it
 * began. Returns how many changed the activity.
 */
export async function applyLiveCommands(cmds: readonly LiveActivityCommand[], d: FormaDB = db, now = Date.now()): Promise<number> {
  let changed = 0
  for (const c of cmds) {
    const a = await getActivity(c.sid, d)
    if (!a || a.endedAt != null) continue
    const state = await getLiveState(c.sid, d)
    const paused = isPaused(state)
    const at = Math.min(now, Math.max(a.startedAt, c.at))
    if (c.c === 'pause' && !paused) {
      await pauseActivity(c.sid, d, at)
      changed++
    } else if (c.c === 'resume' && paused) {
      await resumeActivity(c.sid, d, Math.max(at, state.pauses[state.pauses.length - 1].from))
      changed++
    }
  }
  return changed
}
