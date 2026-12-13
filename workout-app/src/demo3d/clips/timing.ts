/**
 * Timing helpers: turn normalised clip time into rep progress, effort and phases.
 *
 * Progress p: 0 = the START position of the rep (where the loop begins and
 * ends), 1 = the TURNAROUND position. Bench press: 0 = lockout, 1 = bar on the
 * chest. Pushdown: 0 = hands at the chest, 1 = arms extended.
 */
import { clamp01, easeInOutSine, smoothstep } from '../rig/math'
import type { ClipPhase, PhaseKey } from './types'

export interface RepTiming {
  /** Which half is performed first from the start position. Default 'eccentric'. */
  first?: 'eccentric' | 'concentric'
  /** Seconds lowering / lengthening (keep it slow: 1.8–2.5 s). */
  eccentric: number
  /** Seconds lifting / shortening (controlled: 0.9–1.3 s). */
  concentric: number
  /** Seconds paused at the turnaround (p = 1): bottom of a press, peak squeeze of an isolation move. */
  bottomPause?: number
  /** Seconds paused at the start position (p = 0): lockout of a press, stretch of a curl. */
  topPause?: number
  /** Phase labels for the moving halves. Default { eccentric: 'down', concentric: 'up' }. */
  labels?: { eccentric?: PhaseKey; concentric?: PhaseKey; bottom?: PhaseKey; top?: PhaseKey }
}

interface Segment {
  kind: 'eccentric' | 'concentric' | 'pause'
  key: PhaseKey
  from: number
  to: number
  /** progress at the start / end of the segment */
  p0: number
  p1: number
  effort0: number
  effort1: number
}

export interface Rep {
  /** Total seconds — use as the clip's durationSec. */
  durationSec: number
  /** Eased rep progress 0..1 at normalised time t. */
  progress(t: number): number
  /** Effort 0..1 at t (concentric high, eccentric medium, lockout low). */
  effort(t: number): number
  /** Phase list for the clip. */
  phases: ClipPhase[]
  /** Raw segment lookup (advanced). */
  segmentAt(t: number): { kind: Segment['kind']; key: PhaseKey; local: number }
}

/** Concentric easing: firm acceleration, soft finish. */
const easeConcentric = (x: number) => {
  const t = clamp01(x)
  const cubic = t < 0.5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2
  return 0.55 * cubic + 0.45 * easeInOutSine(t)
}
/** Eccentric easing: smooth, controlled, decelerates into the turnaround. */
const easeEccentric = (x: number) => 0.65 * easeInOutSine(x) + 0.35 * smoothstep(x)

export function rep(timing: RepTiming): Rep {
  const first = timing.first ?? 'eccentric'
  const L = {
    eccentric: timing.labels?.eccentric ?? 'down',
    concentric: timing.labels?.concentric ?? 'up',
    bottom: timing.labels?.bottom ?? 'hold',
    top: timing.labels?.top ?? 'hold',
  }
  const order: { kind: Segment['kind']; dur: number; key: PhaseKey; p0: number; p1: number; e: [number, number] }[] = []
  const firstIsEcc = first === 'eccentric'
  // 0 → 1
  order.push({
    kind: firstIsEcc ? 'eccentric' : 'concentric',
    dur: firstIsEcc ? timing.eccentric : timing.concentric,
    key: firstIsEcc ? L.eccentric : L.concentric,
    p0: 0,
    p1: 1,
    e: firstIsEcc ? [0.45, 0.6] : [0.85, 1],
  })
  if (timing.bottomPause) order.push({ kind: 'pause', dur: timing.bottomPause, key: L.bottom, p0: 1, p1: 1, e: firstIsEcc ? [0.65, 0.7] : [1, 0.95] })
  // 1 → 0
  order.push({
    kind: firstIsEcc ? 'concentric' : 'eccentric',
    dur: firstIsEcc ? timing.concentric : timing.eccentric,
    key: firstIsEcc ? L.concentric : L.eccentric,
    p0: 1,
    p1: 0,
    e: firstIsEcc ? [1, 0.85] : [0.6, 0.45],
  })
  if (timing.topPause) order.push({ kind: 'pause', dur: timing.topPause, key: L.top, p0: 0, p1: 0, e: firstIsEcc ? [0.25, 0.25] : [0.3, 0.3] })

  const total = order.reduce((s, o) => s + o.dur, 0)
  let acc = 0
  const segs: Segment[] = order.map((o) => {
    const s: Segment = {
      kind: o.kind,
      key: o.key,
      from: acc / total,
      to: (acc + o.dur) / total,
      p0: o.p0,
      p1: o.p1,
      effort0: o.e[0],
      effort1: o.e[1],
    }
    acc += o.dur
    return s
  })

  const find = (t: number) => {
    const u = ((t % 1) + 1) % 1
    for (const s of segs) if (u < s.to) return { s, local: (u - s.from) / (s.to - s.from) }
    const s = segs[segs.length - 1]
    return { s, local: 1 }
  }

  return {
    durationSec: total,
    phases: segs.map((s) => ({ at: s.from, key: s.key, kind: s.kind })),
    segmentAt(t) {
      const { s, local } = find(t)
      return { kind: s.kind, key: s.key, local }
    },
    progress(t) {
      const { s, local } = find(t)
      if (s.kind === 'pause') return s.p0
      const e = s.kind === 'concentric' ? easeConcentric(local) : easeEccentric(local)
      return s.p0 + (s.p1 - s.p0) * e
    },
    effort(t) {
      const { s, local } = find(t)
      const base = s.effort0 + (s.effort1 - s.effort0) * local
      // soften the step into / out of each segment
      const idx = segs.indexOf(s)
      const prev = segs[(idx - 1 + segs.length) % segs.length]
      const ramp = smoothstep(local / 0.18)
      return prev.effort1 + (base - prev.effort1) * ramp
    },
  }
}

/** Shorthand: eased progress only. */
export function repCycle(t: number, timing: RepTiming): number {
  return rep(timing).progress(t)
}

/** Ping-pong 0→1→0 over the loop with sine easing (for idle / breathing motion). */
export function pingPong(t: number): number {
  return 0.5 - 0.5 * Math.cos(2 * Math.PI * t)
}
