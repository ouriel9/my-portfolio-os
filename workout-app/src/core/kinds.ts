/**
 * v3: what a session or an activity is (V3-SPEC §4.5). Every read path that assumed "a session is
 * a lifting workout" filters through `isLifting`; none compares `kind` with a literal, so a kind a
 * newer build adds stays out of the lifting paths too.
 */
import { ACTIVITY_TYPES, type Activity, type ActivityTypeId, type Session } from './types'

/** True for a lifting session: `kind` missing (every v1 / v2 session), null or empty. */
export const isLifting = (s: Pick<Session, 'kind'>): boolean => !s.kind

/** A guided stretch session (phase 4). */
export const isStretch = (s: Pick<Session, 'kind'>): boolean => s.kind === 'stretch'

/** The lifting sessions of a list, order kept. */
export const liftingOnly = <T extends Pick<Session, 'kind'>>(sessions: readonly T[]): T[] => sessions.filter(isLifting)

/** Finished lifting sessions (endedAt set), order kept. */
export const finishedLifting = <T extends Pick<Session, 'kind' | 'endedAt'>>(sessions: readonly T[]): T[] =>
  sessions.filter((s) => s.endedAt != null && isLifting(s))

/** True when `type` is a catalog id this build knows. */
export const isActivityTypeId = (type: unknown): type is ActivityTypeId =>
  typeof type === 'string' && (ACTIVITY_TYPES as readonly string[]).includes(type)

/**
 * The catalog id an activity is shown and estimated as: its own type when this build knows it,
 * else 'other' ([act §11] 15: an unknown type from a newer backup reads as "Other · <label or id>").
 * The stored `type` is never rewritten, so it survives a round trip.
 */
export const activityTypeOf = (a: Pick<Activity, 'type'>): ActivityTypeId => (isActivityTypeId(a.type) ? a.type : 'other')

/** True while a phone-timer activity runs (endedAt null). */
export const isLiveActivity = (a: Pick<Activity, 'endedAt'>): boolean => a.endedAt == null
