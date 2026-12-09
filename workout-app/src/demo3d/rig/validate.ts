/**
 * Clip validator: samples a clip over its loop and reports anything that would
 * look wrong on screen — unreachable targets, joints at their limits, hands
 * off their handles, feet through the floor, elbows/knees flipping, NaNs,
 * knees not tracking the toes, and prop-specific inconsistencies; and, for
 * clips that declare `expect`, joint ranges and bar paths (clips/rom.ts).
 *
 * Used by `validate.test.ts` (CI) and the dev harness overlay.
 */
import { angleBetween, dist, dot, isFiniteV, normalize, sub, RAD } from './math'
import { type SolvedPose, SIDES } from './pose'
import { landmark } from './landmarks'
import { evaluateClip } from '../clips/evaluate'
import type { AnyClip } from '../clips/types'
import type { PropModel } from '../props/types'
import { checkClipExpectations } from '../clips/rom'

export type IssueKind = 'nan' | 'reach' | 'clamp' | 'warning' | 'contact' | 'floor' | 'flip' | 'knee' | 'prop' | 'rom'

export interface ValidationIssue {
  t: number
  kind: IssueKind
  message: string
  value?: number
}

export interface ValidationReport {
  clipId: string
  ok: boolean
  samples: number
  issues: ValidationIssue[]
  maxReachError: number
  maxContactError: number
}

export interface ValidateOptions {
  samples?: number
  /** Max IK reach error, metres (default 0.015). */
  reachTolerance?: number
  /** Max knee-vs-toe misalignment for planted feet, degrees (default 30). */
  kneeTrackingDeg?: number
}

export function validateClip(clip: AnyClip, opts: ValidateOptions = {}): ValidationReport {
  const samples = opts.samples ?? 48
  const reachTol = opts.reachTolerance ?? 0.015
  const kneeTol = opts.kneeTrackingDeg ?? 30
  const issues: ValidationIssue[] = []
  let maxReach = 0
  let maxContact = 0
  let prev: SolvedPose | null = null
  let first: SolvedPose | null = null
  const push = (i: ValidationIssue) => {
    // keep the report readable: one issue per (kind, message head)
    if (issues.length < 400) issues.push(i)
  }

  for (let i = 0; i < samples; i++) {
    const t = i / samples
    let e
    try {
      e = evaluateClip(clip, t)
    } catch (err) {
      push({ t, kind: 'nan', message: `frame(${t.toFixed(3)}) threw: ${(err as Error).message}` })
      continue
    }
    const s = e.solved
    if (!first) first = s

    // NaN
    for (const [k, v] of Object.entries(s.joints)) {
      if (!isFiniteV(v)) push({ t, kind: 'nan', message: `joint ${k} is not finite` })
    }
    if (!Number.isFinite(e.frame.effort) || e.frame.effort < 0 || e.frame.effort > 1) {
      push({ t, kind: 'nan', message: `effort ${e.frame.effort} outside 0..1` })
    }

    // reach
    for (const [k, v] of Object.entries(s.diagnostics.reachErrors)) {
      maxReach = Math.max(maxReach, v)
      if (v > reachTol) push({ t, kind: 'reach', message: `${k} misses its target by ${(v * 100).toFixed(1)} cm`, value: v })
    }
    for (const c of s.diagnostics.clamped) push({ t, kind: 'clamp', message: c })
    for (const w of s.diagnostics.warnings) push({ t, kind: 'warning', message: w })

    // floor
    for (const side of SIDES) {
      for (const lm of ['Heel', 'Toe'] as const) {
        const p = landmark(s, `${side}${lm}`)
        if (p[1] < -0.01) push({ t, kind: 'floor', message: `${side}${lm} ${(p[1] * 100).toFixed(1)} cm below the floor`, value: p[1] })
      }
    }
    for (const [k, v] of Object.entries(s.joints)) {
      if (v[1] < 0.02 && !/Heel|Toe|Ankle/.test(k)) push({ t, kind: 'floor', message: `${k} touches the floor`, value: v[1] })
    }

    // contacts
    for (const c of clip.contacts ?? []) {
      if (c.during && (t < c.during[0] || t > c.during[1])) continue
      const model = (clip.props as Record<string, PropModel<unknown>>)[c.prop]
      if (!model) {
        push({ t, kind: 'contact', message: `contact references unknown prop "${c.prop}"` })
        continue
      }
      const anchors = model.anchors(e.propStates[c.prop])
      const a = anchors[c.anchor]
      if (!a) {
        push({ t, kind: 'contact', message: `prop "${c.prop}" has no anchor "${c.anchor}" (has: ${Object.keys(anchors).join(', ')})` })
        continue
      }
      const p = landmark(s, c.landmark)
      let err: number
      if ((c.mode ?? 'point') === 'surface') {
        if (!a.normal) {
          push({ t, kind: 'contact', message: `anchor ${c.prop}.${c.anchor} has no normal for a surface contact` })
          continue
        }
        err = Math.abs(dot(sub(p, a.p), normalize(a.normal)))
      } else {
        err = dist(p, a.p)
      }
      const tol = c.tolerance ?? ((c.mode ?? 'point') === 'surface' ? 0.02 : 0.015)
      maxContact = Math.max(maxContact, err)
      if (err > tol) {
        push({
          t,
          kind: 'contact',
          message: `${c.landmark} is ${(err * 100).toFixed(1)} cm off ${c.prop}.${c.anchor} (tolerance ${(tol * 100).toFixed(1)} cm)`,
          value: err,
        })
      }
      // grip axis: the thumb must lie along the handle
      if (a.axis && /Grip$/.test(c.landmark)) {
        const side = c.landmark[0] as 'l' | 'r'
        const hand = s.frames[`${side}Hand`]
        const thumbAxis = hand.x
        const ang = angleBetween(thumbAxis, a.axis) * RAD
        const off = Math.min(ang, 180 - ang)
        if (off > 25) push({ t, kind: 'contact', message: `${c.landmark}: handle axis is ${off.toFixed(0)}° off the fist`, value: off })
      }
    }

    // prop self-checks
    for (const [k, model] of Object.entries(clip.props as Record<string, PropModel<unknown>>)) {
      for (const msg of model.check?.(e.propStates[k]) ?? []) push({ t, kind: 'prop', message: `${k}: ${msg}` })
    }

    // knees track the toes on planted feet
    for (const side of SIDES) {
      const leg = e.frame.pose.legs?.[side]
      if (!leg || !('plant' in leg)) continue
      const kneeFlex = s.angles[`${side}Knee`]
      if (kneeFlex < 20) continue
      const hinge = s.hinges[`${side}Knee`]
      const toe = s.frames[`${side}Foot`].z
      const dev = Math.asin(Math.min(1, Math.abs(dot(hinge, toe)))) * RAD
      if (dev > kneeTol) push({ t, kind: 'knee', message: `${side} knee is ${dev.toFixed(0)}° off the toe line (caving / flaring)`, value: dev })
    }

    // hinge flips between samples
    if (prev) checkFlips(prev, s, t, push)
    prev = s
  }
  if (prev && first) checkFlips(prev, first, 1, push)

  // documented ranges of motion and bar paths (V3-SPEC §8.8); a waived expectation is reported elsewhere (rom.test.ts)
  for (const r of checkClipExpectations(clip)) {
    if (!r.ok && !r.waived) push({ t: r.t, kind: 'rom', message: r.message, value: r.value })
  }

  return {
    clipId: clip.id,
    ok: issues.length === 0,
    samples,
    issues,
    maxReachError: maxReach,
    maxContactError: maxContact,
  }
}

function checkFlips(a: SolvedPose, b: SolvedPose, t: number, push: (i: ValidationIssue) => void) {
  for (const k of ['lElbow', 'rElbow', 'lKnee', 'rKnee'] as const) {
    const d = dot(a.hinges[k], b.hinges[k])
    if (d < 0.5) push({ t, kind: 'flip', message: `${k} hinge jumps ${(Math.acos(Math.max(-1, Math.min(1, d))) * RAD).toFixed(0)}° between samples`, value: d })
  }
}

/** Human-readable one-line-per-issue summary (deduplicated). */
export function formatReport(r: ValidationReport): string {
  if (r.ok) return `${r.clipId}: OK (max reach ${(r.maxReachError * 100).toFixed(2)} cm, max contact ${(r.maxContactError * 100).toFixed(2)} cm)`
  const seen = new Map<string, { n: number; t: number }>()
  for (const i of r.issues) {
    const key = `${i.kind}: ${i.message.replace(/-?\d+(\.\d+)?/g, '#')}`
    const s = seen.get(key)
    if (s) s.n++
    else seen.set(key, { n: 1, t: i.t })
  }
  const lines = [...seen.entries()].map(([k, v]) => {
    const ex = r.issues.find((i) => `${i.kind}: ${i.message.replace(/-?\d+(\.\d+)?/g, '#')}` === k)!
    return `  - [${ex.kind}] ${ex.message} @t=${v.t.toFixed(3)}${v.n > 1 ? ` (+${v.n - 1} more samples)` : ''}`
  })
  return `${r.clipId}: ${r.issues.length} issue(s)\n${lines.join('\n')}`
}

