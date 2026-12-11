/**
 * 3.1.0 (V3-SPEC §18.5): the "tennis with heart rate" setup check. One line per thing the effort
 * from heart rate needs: Garmin Connect sharing with Health Connect, the heart-rate read, tennis
 * added automatically, the last imported tennis carrying heart rate, and the profile's maximum and
 * resting heart rate. Pure: the caller reads the status, the settings and the last tennis entry.
 */
import { zoneProfile } from '@/core/importMap'
import type { ActivityTypeId, Profile } from '@/core/types'
import type { HcPermission } from '@/native/healthConnect'
import type { HcState } from './status'

export type SetupCheckId = 'sharing' | 'hr-read' | 'auto' | 'last' | 'max' | 'rest'
/** ok: ready · approx: works, the effort is approximate · missing: something to do · checking · none: nothing to judge yet. */
export type SetupState = 'ok' | 'approx' | 'missing' | 'checking' | 'none'

/** The sub-case a line's text depends on. */
export type SetupDetail =
  | 'ok'
  | 'web'
  | 'old-android'
  | 'not-connected'
  | 'off'
  | 'error'
  | 'install'
  | 'checking'
  | 'own'
  | 'age'
  | 'ignored'
  | 'too-close'
  | 'missing'
  | 'with-hr'
  | 'without-hr'
  | 'none'

export interface SetupCheck {
  id: SetupCheckId
  state: SetupState
  detail: SetupDetail
  /** A number the line shows (the heart rate used), or the last tennis entry's start. */
  value?: number
}

export interface SetupInput {
  hc: HcState
  /** Android 13 or lower: Garmin does not share with Health Connect there. */
  oldAndroid: boolean
  granted: readonly HcPermission[]
  auto: readonly ActivityTypeId[]
  profile: Profile | null | undefined
  /** The newest imported tennis entry: when it started and whether it has a heart-rate series. */
  lastTennis: { startedAt: number; hasHr: boolean } | null | undefined
  now?: number
}

export function tennisHrChecks({ hc, oldAndroid, granted, auto, profile, lastTennis, now = Date.now() }: SetupInput): SetupCheck[] {
  const out: SetupCheck[] = []

  // 1. Garmin Connect → Health Connect (the existing status, row 22).
  const sharing = ((): Pick<SetupCheck, 'state' | 'detail'> => {
    if (hc === 'checking') return { state: 'checking', detail: 'checking' }
    if (hc === 'web') return { state: 'missing', detail: 'web' }
    if (oldAndroid) return { state: 'missing', detail: 'old-android' }
    switch (hc) {
      case 'connected':
        return { state: 'ok', detail: 'ok' }
      case 'not-connected':
        return { state: 'missing', detail: 'not-connected' }
      case 'off':
        return { state: 'missing', detail: 'off' }
      case 'error':
        return { state: 'missing', detail: 'error' }
      default:
        return { state: 'missing', detail: 'install' }
    }
  })()
  out.push({ id: 'sharing', ...sharing })

  // 2. The heart-rate read, once Health Connect is connected (it is asked with the workouts read).
  if (hc === 'connected' || hc === 'error') {
    out.push(granted.includes('heartRate') ? { id: 'hr-read', state: 'ok', detail: 'ok' } : { id: 'hr-read', state: 'missing', detail: 'missing' })
  }

  // 3. Tennis added at once (else it waits in History).
  out.push(auto.includes('tennis') ? { id: 'auto', state: 'ok', detail: 'ok' } : { id: 'auto', state: 'missing', detail: 'missing' })

  // 4. The last imported tennis: did its heart rate arrive?
  if (lastTennis === undefined) out.push({ id: 'last', state: 'checking', detail: 'checking' })
  else if (!lastTennis) out.push({ id: 'last', state: 'none', detail: 'none' })
  else
    out.push(
      lastTennis.hasHr
        ? { id: 'last', state: 'ok', detail: 'with-hr', value: lastTennis.startedAt }
        : { id: 'last', state: 'missing', detail: 'without-hr', value: lastTennis.startedAt },
    )

  // 5–6. The profile values the zones and the effort need (core/importMap zoneProfile).
  const p = profile ?? {}
  const { maxHr, restingHr } = zoneProfile(p, now)
  const ownMax = p.maxHr != null && maxHr != null && Math.round(p.maxHr) === maxHr
  if (maxHr == null) out.push({ id: 'max', state: 'missing', detail: 'missing' })
  else out.push({ id: 'max', state: ownMax ? 'ok' : 'approx', detail: ownMax ? 'own' : 'age', value: maxHr })
  if (restingHr != null) out.push({ id: 'rest', state: 'ok', detail: 'own', value: restingHr })
  // A typed resting HR the zones leave out: with an estimated maximum (it counts once the maximum is
  // typed in), or less than 20 bpm under the lifter's own maximum (zoneProfile).
  else if (p.restingHr != null) out.push({ id: 'rest', state: 'approx', detail: ownMax ? 'too-close' : 'ignored', value: Math.round(p.restingHr) })
  else out.push({ id: 'rest', state: 'approx', detail: 'missing' })

  return out
}

/** The settings row's one-line status: how many lines need doing, else ready (approximate or not). */
export function setupSummary(checks: readonly SetupCheck[]): { missing: number; approx: boolean; checking: boolean } {
  return {
    missing: checks.filter((c) => c.state === 'missing').length,
    approx: checks.some((c) => c.state === 'approx'),
    checking: checks.some((c) => c.state === 'checking'),
  }
}
