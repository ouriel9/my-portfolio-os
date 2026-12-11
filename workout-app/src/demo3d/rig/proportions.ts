/**
 * Anthropometry of the Spotter mannequin: a ~178 cm athletic male.
 *
 * Segment lengths follow Winter's / Drillis–Contini fractions of stature H.
 * Every length is in metres. These numbers are the single source of truth for
 * the solver, the body geometry, the body-surface landmarks used by the
 * validator, and the equipment "fit" helpers — never hard-code body sizes in
 * clips; import them from here.
 */
import type { V3 } from './math'

export const HEIGHT = 1.78
const H = HEIGHT

/* ── Joint heights in the neutral standing pose (floor = 0) ── */
export const HIP_HEIGHT = 0.53 * H // 0.943 — hip joint centres
export const KNEE_HEIGHT = 0.285 * H // 0.507
export const ANKLE_HEIGHT = 0.039 * H // 0.069 — ankle joint above the sole
export const SHOULDER_HEIGHT = 0.818 * H // 1.456 — glenohumeral joint centres

/* ── Segment lengths (joint centre to joint centre) ── */
export const UPPER_ARM = 0.186 * H // 0.331 shoulder → elbow
export const FOREARM = 0.146 * H // 0.260 elbow → wrist
export const HAND = 0.108 * H // 0.192 wrist → fingertip
export const THIGH = 0.245 * H // 0.436 hip → knee
export const SHANK = 0.246 * H // 0.438 knee → ankle
export const FOOT = 0.152 * H // 0.271 heel → toe tip

/* ── Widths ── */
export const SHOULDER_HALF_WIDTH = 0.2 // glenohumeral joint half-separation
export const HIP_HALF_WIDTH = 0.09 // hip joint half-separation

/* ── Spine chain (local offsets; pelvis frame origin = midpoint of hip joints) ── */
/** L5/S1 relative to the pelvis frame. */
export const LUMBAR_ORIGIN: V3 = [0, 0.09, -0.04]
/** T12/L1 relative to the lumbar frame. */
export const LUMBAR_LENGTH = 0.16
/** Neck base relative to the thorax frame (origin T12/L1). */
export const NECK_ORIGIN: V3 = [0, 0.29, -0.02]
/** Head pivot (atlanto-occipital) relative to the neck frame. */
export const NECK_LENGTH = 0.1
/** Shoulder socket relative to the thorax frame (x is ± by side). */
export const SHOULDER_SOCKET: V3 = [SHOULDER_HALF_WIDTH, SHOULDER_HEIGHT - (HIP_HEIGHT + 0.09 + LUMBAR_LENGTH), 0.04]
/** Hip socket relative to the pelvis frame (x is ± by side). */
export const HIP_SOCKET: V3 = [HIP_HALF_WIDTH, 0, 0]

/* ── Scapular travel of the shoulder joint, thorax frame, metres per unit input ── */
export const SCAPULA_ELEVATION = 0.05 // +1 = full shrug
export const SCAPULA_DEPRESSION = 0.022 // −1 = full depression
export const SCAPULA_PROTRACTION: V3 = [-0.02, 0, 0.055] // +1 = full protraction (forward, slightly medial)
export const SCAPULA_RETRACTION: V3 = [-0.025, 0, -0.04] // −1 = full retraction (back + medial)

/* ── Joint limits (degrees) ── */
export const LIMITS = {
  elbowFlex: [0, 150] as const,
  kneeFlex: [0, 150] as const,
  wristFlex: [-70, 80] as const,
  ankleFlex: [-50, 30] as const, // − plantar flexion, + dorsiflexion
}

/* ── Hand ──
 * Hand frame: origin at the wrist centre, +Y toward the knuckles (fingers),
 * +Z out of the palm, X = Y × Z. Thumb points −X on the left hand, +X on the right.
 */
/** Centre of a gripped handle (inside the fist), in the hand frame. */
export const GRIP_OFFSET: V3 = [0, 0.082, 0.03]
/** Palm centre in the hand frame. */
export const PALM_CENTER: V3 = [0, 0.055, 0.012]
export const HANDLE_RADIUS = 0.015

/* ── Foot ──
 * Foot frame: origin at the ankle joint, +Y = sole normal (up when standing),
 * +Z toward the toes, X = Y × Z (figure's left when standing).
 */
export const HEEL_BACK = 0.06 // heel back edge behind the ankle
export const TOE_FRONT = FOOT - HEEL_BACK // 0.211 toe tip ahead of the ankle
export const BALL_OF_FOOT = 0.15 // metatarsal heads ahead of the ankle (calf-raise pivot)
export const FOOT_HALF_WIDTH = 0.052

/* ── Body surface (used by landmarks AND by the mannequin geometry) ──
 * Torso cross-sections in the neutral standing pose. `r` is height above the
 * pelvis origin (hip-joint level); `hw` half-width; `front`/`back` are the
 * world-Z of the front and back surface; `n` the superellipse exponent.
 */
export interface TorsoStation {
  r: number
  hw: number
  front: number
  back: number
  n: number
}
export const TORSO_STATIONS: TorsoStation[] = [
  { r: -0.108, hw: 0.0, front: 0.0, back: -0.06, n: 2.2 },
  { r: -0.105, hw: 0.07, front: 0.022, back: -0.084, n: 2.2 },
  { r: -0.094, hw: 0.115, front: 0.048, back: -0.11, n: 2.3 },
  { r: -0.072, hw: 0.145, front: 0.066, back: -0.124, n: 2.4 },
  { r: -0.04, hw: 0.16, front: 0.082, back: -0.128, n: 2.5 },
  { r: 0.0, hw: 0.17, front: 0.092, back: -0.126, n: 2.5 },
  { r: 0.05, hw: 0.17, front: 0.098, back: -0.115, n: 2.5 },
  { r: 0.1, hw: 0.163, front: 0.1, back: -0.098, n: 2.4 },
  { r: 0.16, hw: 0.152, front: 0.1, back: -0.088, n: 2.3 },
  { r: 0.22, hw: 0.151, front: 0.103, back: -0.088, n: 2.3 },
  { r: 0.28, hw: 0.158, front: 0.11, back: -0.098, n: 2.4 },
  { r: 0.34, hw: 0.17, front: 0.122, back: -0.107, n: 2.6 },
  { r: 0.39, hw: 0.178, front: 0.124, back: -0.112, n: 2.7 },
  { r: 0.44, hw: 0.184, front: 0.116, back: -0.112, n: 2.8 },
  { r: 0.48, hw: 0.188, front: 0.1, back: -0.106, n: 2.9 },
  { r: 0.51, hw: 0.183, front: 0.082, back: -0.099, n: 2.9 },
  { r: 0.535, hw: 0.162, front: 0.06, back: -0.093, n: 2.7 },
  { r: 0.553, hw: 0.13, front: 0.042, back: -0.093, n: 2.5 },
  { r: 0.567, hw: 0.1, front: 0.037, back: -0.096, n: 2.25 },
  { r: 0.579, hw: 0.084, front: 0.035, back: -0.098, n: 2.1 },
  { r: 0.592, hw: 0.075, front: 0.034, back: -0.098, n: 2.0 },
]
/** Neck radius and head pivot. */
export const NECK_RADIUS = 0.058

/** Distance from the hip-joint line down to the seat surface when sitting upright. */
export const SIT_DEPTH = 0.092
/** Distance from the hip-joint line to the back of the pelvis (sacrum / glutes) when lying supine on a pad. */
export const SUPINE_PELVIS_DEPTH = 0.118

/**
 * Limb cross-section profiles along the WHOLE limb (the arm is one continuous
 * skinned surface from the shoulder dome to the wrist; the leg from the hip to
 * the ankle). `y` is metres from the proximal joint along the bone axis,
 * `rl` the lateral (X) radius, `rap` the antero-posterior (Z) radius, `ap` an
 * AP offset of the section centre (calf bulges backward).
 */
export interface LimbStation {
  y: number
  rl: number
  rap: number
  ap?: number
}
export const ARM_PROFILE: LimbStation[] = [
  { y: 0.0, rl: 0.05, rap: 0.05 },
  { y: 0.04, rl: 0.053, rap: 0.052 },
  { y: 0.1, rl: 0.052, rap: 0.052 },
  { y: 0.17, rl: 0.049, rap: 0.052 },
  { y: 0.24, rl: 0.045, rap: 0.047 },
  { y: 0.29, rl: 0.043, rap: 0.041 },
  { y: 0.325, rl: 0.043, rap: 0.038 },
  { y: 0.36, rl: 0.046, rap: 0.04 },
  { y: 0.41, rl: 0.044, rap: 0.039 },
  { y: 0.47, rl: 0.037, rap: 0.034 },
  { y: 0.53, rl: 0.029, rap: 0.031 },
  { y: 0.575, rl: 0.023, rap: 0.029 },
  { y: 0.591, rl: 0.022, rap: 0.029 },
]
export const LEG_PROFILE: LimbStation[] = [
  { y: 0.0, rl: 0.088, rap: 0.088 },
  { y: 0.06, rl: 0.091, rap: 0.089 },
  { y: 0.15, rl: 0.087, rap: 0.083 },
  { y: 0.26, rl: 0.077, rap: 0.073 },
  { y: 0.35, rl: 0.066, rap: 0.062 },
  { y: 0.4, rl: 0.057, rap: 0.054 },
  { y: 0.436, rl: 0.052, rap: 0.051 },
  { y: 0.47, rl: 0.05, rap: 0.05 },
  { y: 0.53, rl: 0.053, rap: 0.056, ap: -0.009 },
  { y: 0.6, rl: 0.052, rap: 0.057, ap: -0.012 },
  { y: 0.68, rl: 0.045, rap: 0.046, ap: -0.008 },
  { y: 0.77, rl: 0.037, rap: 0.036, ap: -0.002 },
  { y: 0.84, rl: 0.033, rap: 0.032 },
  { y: 0.874, rl: 0.031, rap: 0.031 },
]

/** Sample a limb profile at y metres from the proximal joint (smooth between stations). */
export function sampleLimb(profile: LimbStation[], y: number): LimbStation {
  if (y <= profile[0].y) return profile[0]
  const last = profile[profile.length - 1]
  if (y >= last.y) return last
  let i = 1
  while (profile[i].y < y) i++
  const a = profile[i - 1]
  const b = profile[i]
  const k0 = (y - a.y) / (b.y - a.y)
  const k = k0 * k0 * (3 - 2 * k0)
  return {
    y,
    rl: a.rl + (b.rl - a.rl) * k,
    rap: a.rap + (b.rap - a.rap) * k,
    ap: (a.ap ?? 0) + ((b.ap ?? 0) - (a.ap ?? 0)) * k,
  }
}

/** Sample the torso profile at height r (Catmull-Rom between stations). */
export function sampleTorso(r: number): TorsoStation {
  const s = TORSO_STATIONS
  if (r <= s[0].r) return s[0]
  if (r >= s[s.length - 1].r) return s[s.length - 1]
  let i = 1
  while (s[i].r < r) i++
  const p1 = s[i - 1]
  const p2 = s[i]
  const p0 = s[Math.max(0, i - 2)]
  const p3 = s[Math.min(s.length - 1, i + 1)]
  const t = (r - p1.r) / (p2.r - p1.r)
  const cr = (a: number, b: number, c: number, d: number) =>
    0.5 * (2 * b + (-a + c) * t + (2 * a - 5 * b + 4 * c - d) * t * t + (-a + 3 * b - 3 * c + d) * t * t * t)
  return {
    r,
    hw: Math.max(0, cr(p0.hw, p1.hw, p2.hw, p3.hw)),
    front: cr(p0.front, p1.front, p2.front, p3.front),
    back: cr(p0.back, p1.back, p2.back, p3.back),
    n: cr(p0.n, p1.n, p2.n, p3.n),
  }
}
