/**
 * v3 (decision 17, V3-SPEC §7.8): a workout's device numbers for History. The headline calories
 * are the device's when it sent any (Garmin's without the resting share), else Spotter's estimate.
 */
import { metricsKcal } from '@/core/heartRate'
import type { MetricsSource, Session } from '@/core/types'

export interface DeviceEnergy {
  /** Active kcal (the headline); null when the device sent no calories. */
  active: number | null
  /** The device's own total (resting included), for the details sheet. */
  raw: number | null
  /** The device stated active kcal itself (Health Connect); else the app took the resting share off. */
  stated: boolean
  source: MetricsSource
  hrAvg: number | null
  hrMax: number | null
}

export function deviceEnergy(s: Pick<Session, 'metrics' | 'startedAt' | 'endedAt'>, kg: number | null | undefined): DeviceEnergy | null {
  const m = s.metrics
  if (!m) return null
  const durationSec = s.endedAt != null ? Math.max(0, (s.endedAt - s.startedAt) / 1000) : 0
  const k = metricsKcal(m, kg, durationSec)
  const hrAvg = m.hrAvg != null && Number.isFinite(m.hrAvg) && m.hrAvg > 0 ? Math.round(m.hrAvg) : null
  const hrMax = m.hrMax != null && Number.isFinite(m.hrMax) && m.hrMax > 0 ? Math.round(m.hrMax) : null
  if (!k && hrAvg == null) return null
  const parts = m.source === 'watch' && m.garmin?.parts?.some((p) => p.kc != null)
  return {
    active: k ? k.active : null,
    raw: k ? k.raw : null,
    stated: !parts && m.kcalActive != null,
    source: m.source,
    hrAvg,
    hrMax,
  }
}
