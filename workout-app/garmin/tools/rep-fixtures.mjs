// Synthetic sets for the rep counter (source/RepCount.mc, tools/rep-count.test.mjs, D71): what
// a watch's accelerometer would read on the wrist during one set, from a model of the movement.
//
// The model. The wrist follows the movement's path in the world (metres) while the watch turns
// with the forearm; the accelerometer reads the specific force in the watch's own axes,
// R(t)ᵀ · (a(t) + g·up), in milli-g, 25 samples a second. The watch sits on the wrist at a random
// fixed angle (so the motion lands on every axis), and the reading carries white noise, a hand
// tremor (8–11 Hz) and a slow wander of the wrist's angle. A rep is lowering and lifting (or
// lifting and lowering) along a minimum-jerk profile, with pauses at either end and a tempo that
// varies rep to rep and slows with fatigue. Around the reps: a quiet start, the unrack or the
// dumbbells picked up, a pause mid-set, a partial rep, the re-rack or the dumbbells put down, a
// shake of the hand. The truth is the full reps (a partial below half the range is not one).
//
// This is a model, not the owner's wrist: tools/rep-count.test.mjs also replays every recorded
// set in tools/fixtures/reps/*.json ({hz, mv, truth, x, y, z}), so real sets can join the same
// test when they exist (GARMIN.md, device checks R1–R7).

/** A seeded PRNG (mulberry32): the same seed, the same set. */
export function rng(seed) {
  let a = seed >>> 0
  const next = () => {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
  const gauss = () => {
    const u = Math.max(next(), 1e-12)
    return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * next())
  }
  return { next, gauss, range: (lo, hi) => lo + (hi - lo) * next(), int: (lo, hi) => lo + Math.floor((hi - lo + 1) * next()) }
}

// ---- 3-D helpers ----------------------------------------------------------------------------

const G = 9.80665
const rotX = (a) => [[1, 0, 0], [0, Math.cos(a), -Math.sin(a)], [0, Math.sin(a), Math.cos(a)]]
const rotY = (a) => [[Math.cos(a), 0, Math.sin(a)], [0, 1, 0], [-Math.sin(a), 0, Math.cos(a)]]
const rotZ = (a) => [[Math.cos(a), -Math.sin(a), 0], [Math.sin(a), Math.cos(a), 0], [0, 0, 1]]
const mul = (A, B) => A.map((r) => [0, 1, 2].map((j) => r[0] * B[0][j] + r[1] * B[1][j] + r[2] * B[2][j]))
const tr = (A) => [0, 1, 2].map((i) => [A[0][i], A[1][i], A[2][i]])
const app = (A, v) => A.map((r) => r[0] * v[0] + r[1] * v[1] + r[2] * v[2])
const I3 = [[1, 0, 0], [0, 1, 0], [0, 0, 1]]
const deg = (d) => (d * Math.PI) / 180

/** Minimum jerk from 0 to 1 over s in [0, 1]. */
const mj = (s) => (s <= 0 ? 0 : s >= 1 ? 1 : s * s * s * (10 - 15 * s + 6 * s * s))

/** A random rotation (the watch's place on the wrist): yaw, pitch, roll each anywhere. */
function randomMount(r) {
  return mul(mul(rotZ(r.range(-Math.PI, Math.PI)), rotY(r.range(-0.7, 0.7))), rotX(r.range(-Math.PI, Math.PI)))
}

// ---- the movements ----------------------------------------------------------------------------
// Each maps u (0 the rest position of the set, 1 the other end of the range) to the wrist's place
// (m, x forward, y left, z up) and the forearm's rotation. `startAtTop`: a rep goes 0 -> 1 -> 0
// starting from the lockout (press, squat) or from the bottom (curl, raise); the profile is the
// same, only the names of the phases differ.

export const MOVES = {
  // Bench press: the wrist goes down 40 cm and back, the forearm stays upright.
  bench: { mv: 1, pos: (u) => [0, 0, -0.4 * u], rot: (u) => rotY(deg(4 * u)), down: 'ecc' },
  // Overhead press: up 45 cm, a little forward.
  ohp: { mv: 1, pos: (u) => [0.05 * u, 0, -0.45 * u], rot: (u) => rotY(deg(-6 * u)), down: 'ecc' },
  // Dip / push-up: the body moves 30 cm, the wrist on the bars or the floor moves less but tilts.
  pushup: { mv: 1, pos: (u) => [0.02 * u, 0, -0.12 * u], rot: (u) => rotY(deg(25 * u)), down: 'ecc' },
  // Lat pulldown: the bar comes down 50 cm, the forearm turns a little.
  pulldown: { mv: 2, pos: (u) => [0.05 * u, 0, -0.5 * u], rot: (u) => rotY(deg(15 * u)), down: 'con' },
  // Seated cable row: the hands come in 35 cm, level.
  row: { mv: 2, pos: (u) => [-0.35 * u, 0, 0.03 * u], rot: (u) => rotY(deg(-12 * u)), down: 'con' },
  // Barbell squat: the bar on the back, the hands with it: down 45 cm, the trunk leans.
  squat: { mv: 3, pos: (u) => [0.08 * u, 0, -0.45 * u], rot: (u) => rotY(deg(25 * u)), down: 'ecc' },
  // Romanian deadlift: the hands hang, down 40 cm, the arms swing a little.
  rdl: { mv: 3, pos: (u) => [0.06 * u, 0, -0.4 * u], rot: (u) => rotY(deg(12 * u)), down: 'ecc' },
  // Hip thrust: the bar on the hips, up 18 cm.
  thrust: { mv: 3, pos: (u) => [0, 0, -0.18 * u], rot: (u) => rotY(deg(20 * u)), down: 'ecc' },
  // Dumbbell curl: the elbow bends 135°, the wrist on a 30 cm arc.
  curl: { mv: 4, pos: (u) => arc(0.3, deg(135 * u), 'y'), rot: (u) => rotY(-deg(135 * u)), down: 'con' },
  // Rope pushdown: the forearm from level to down, 85°.
  pushdown: { mv: 4, pos: (u) => arc(0.3, deg(90 - 85 * u), 'y'), rot: (u) => rotY(-deg(90 - 85 * u)), down: 'ecc' },
  // Lateral raise: the arm out to the side, 85°, a 60 cm arc.
  lateral: { mv: 5, pos: (u) => arc(0.6, deg(85 * u), 'x'), rot: (u) => rotX(deg(85 * u)), down: 'con' },
  // Face pull: the hands to the face, the forearms turn up 80°.
  facepull: { mv: 5, pos: (u) => [-0.35 * u, 0, 0.12 * u], rot: (u) => rotY(-deg(80 * u)), down: 'con' },
  // Pec deck: a level arc of 70°, the forearm upright (gravity does not move on the axes).
  pecdeck: { mv: 6, pos: (u) => [0.55 * Math.sin(deg(70 * u)), 0.55 * (1 - Math.cos(deg(70 * u))), 0], rot: (u) => rotZ(deg(70 * u)), down: 'con' },
}

/** A point on an arc of radius r turned by a from hanging (about y: forward; about x: sideways). */
function arc(r, a, about) {
  return about === 'y' ? [r * Math.sin(a), 0, -r * Math.cos(a) + r] : [0, r * Math.sin(a), -r * Math.cos(a) + r]
}

// ---- one set ----------------------------------------------------------------------------------

/**
 * One set of `move` (a key of MOVES) as samples, and its truth.
 * opts: seed, reps, hz (25), tempo (seconds of one rep's moving part, default 2.6), edges (the
 * unrack / re-rack or pick-up / put-down, a shake: default true), pauseMid, partial (a last
 * partial rep's share of the range, counted when ≥ 0.5), fatigue (the last reps up to this much
 * slower), noise (1 = the default noise).
 */
export function makeSet(move, opts = {}) {
  const M = MOVES[move]
  const r = rng(opts.seed ?? 1)
  const hz = opts.hz ?? 25
  const sim = 100 // the model's own rate; the watch reads every 4th sample at 25 Hz
  const reps = opts.reps ?? 8
  const tempo = opts.tempo ?? 2.6
  const edges = opts.edges ?? true
  const noise = opts.noise ?? 1
  const fatigue = opts.fatigue ?? 1.6
  // The timeline of the movement parameter u (0..1) and of extra displacements (the edges).
  const seg = [] // [duration s, u(t) for t in [0, d], extra(t) -> [dx, dy, dz, tilt]]
  const hold = (d, u) => seg.push([d, () => u, null])
  const move01 = (d, from, to) => seg.push([d, (t) => from + (to - from) * mj(t / d), null])
  const kind = M.mv === 1 || M.mv === 3 ? 'bar' : M.mv === 4 || M.mv === 5 ? 'dumbbell' : 'handle'
  hold(r.range(0.8, 2.5), 0)
  let lead = null
  if (edges) {
    // The unrack (a bar: out 25 cm and up off the hooks), the dumbbells picked up (from the
    // floor by the bench: up 50 cm, the trunk straightens), or the handles taken (30 cm).
    lead = kind === 'bar' ? { d: [0.25, 0, 0.05], tilt: 5, t: r.range(1.0, 1.6) } : kind === 'dumbbell' ? { d: [0.1, 0, 0.5], tilt: 35, t: r.range(1.2, 2.0) } : { d: [0.3, 0, 0.1], tilt: 20, t: r.range(0.8, 1.4) }
  }
  let truth = 0
  const period = []
  for (let i = 0; i < reps; i++) {
    const slow = 1 + (fatigue - 1) * Math.max(0, (i - reps * 0.6) / (reps * 0.4)) // the last 40 % slow down
    const t = tempo * r.range(0.85, 1.15)
    const con = (t * 0.4) * slow // the lift
    const ecc = t * 0.6 * r.range(0.9, 1.1)
    const pTop = r.range(0, 0.5)
    const pBot = r.range(0, 0.4)
    // u goes 0 -> 1 -> 0. For 'ecc' moves the first half is the lowering (press, squat), else the lift.
    const first = M.down === 'ecc' ? ecc : con
    const second = M.down === 'ecc' ? con : ecc
    move01(first, 0, 1)
    hold(pBot, 1)
    move01(second, 1, 0)
    hold(pTop, 0)
    period.push(first + second + pTop + pBot)
    truth++
    if (opts.pauseMid && i === Math.floor(reps / 2)) hold(r.range(3, 5), 0)
  }
  if (opts.partial) {
    const p = opts.partial
    move01(tempo * 0.4, 0, p)
    hold(0.3, p)
    move01(tempo * 0.4, p, 0)
    if (p >= 0.5) truth++
  }
  hold(r.range(0.3, 1.0), 0)
  let tail = null
  if (edges) tail = { ...lead, t: r.range(1.0, 1.8) }
  const shake = edges && (opts.shake ?? true)
  // Render: the whole timeline at `sim` Hz.
  const total = (lead ? lead.t + 0.4 : 0) + seg.reduce((s, x) => s + x[0], 0) + (tail ? tail.t + 0.5 : 0) + (shake ? 1.3 : 0)
  const n = Math.ceil(total * sim)
  const uOf = new Float64Array(n)
  const extra = Array.from({ length: n }, () => [0, 0, 0, 0])
  let k = 0
  const leadN = lead ? Math.round((lead.t + 0.4) * sim) : 0
  for (; k < leadN; k++) {
    // The lead comes before the reps: from (d, tilt) to the start position.
    const s = mj(k / sim / lead.t)
    for (let j = 0; j < 3; j++) extra[k][j] = lead.d[j] * (1 - s)
    extra[k][3] = lead.tilt * (1 - s)
  }
  for (const [d, f] of seg) {
    const m = Math.round(d * sim)
    for (let i = 0; i < m && k < n; i++, k++) uOf[k] = f(i / sim)
  }
  const restU = uOf[k - 1] ?? 0
  if (tail) {
    const m = Math.round((tail.t + 0.5) * sim)
    for (let i = 0; i < m && k < n; i++, k++) {
      const s = mj(i / sim / tail.t)
      uOf[k] = restU
      for (let j = 0; j < 3; j++) extra[k][j] = -tail.d[j] * s * 0.9
      extra[k][3] = tail.tilt * s
    }
  }
  if (shake) {
    // A shake of the hand after the set: 4 Hz, 2 cm, a second.
    const m = Math.round(1.3 * sim)
    const base = k > 0 ? extra[k - 1].slice() : [0, 0, 0, 0]
    for (let i = 0; i < m && k < n; i++, k++) {
      uOf[k] = restU
      const w = i < sim ? 0.02 * Math.sin(2 * Math.PI * 4 * (i / sim)) : 0
      extra[k] = [base[0], base[1] + w, base[2], base[3]]
    }
  }
  for (; k < n; k++) {
    uOf[k] = restU
    extra[k] = extra[k - 1]?.slice() ?? [0, 0, 0, 0]
  }
  // Positions and rotations, then the acceleration by central differences.
  const mount = randomMount(r)
  const wanderAx = [r.gauss(), r.gauss(), r.gauss()]
  const wanderSpeed = r.range(-3, 3) // degrees over the set
  // The wrist's place and the watch's rotation at model sample i (only where the watch reads).
  const P = (i) => {
    const p = M.pos(uOf[i])
    const e = extra[i]
    return [p[0] + e[0], p[1] + e[1], p[2] + e[2]]
  }
  const R = (i) => {
    const w = deg(wanderSpeed * (i / n)) // slow wander about a random axis (small)
    const wander = mul(mul(rotX(w * wanderAx[0]), rotY(w * wanderAx[1])), rotZ(w * wanderAx[2]))
    return mul(mul(mul(rotY(deg(extra[i][3])), M.rot(uOf[i])), wander), mount)
  }
  const step = Math.round(sim / hz)
  const x = []
  const y = []
  const z = []
  const tremor = { f: r.range(8, 11), a: 8 * noise, dir: [r.gauss(), r.gauss(), r.gauss()] }
  const tn = Math.hypot(...tremor.dir)
  for (let i = step; i < n - step; i += step) {
    const p0 = P(i - 1)
    const p1 = P(i)
    const p2 = P(i + 1)
    const a = [0, 1, 2].map((j) => (p2[j] - 2 * p1[j] + p0[j]) * sim * sim)
    const f = app(tr(R(i)), [a[0], a[1], a[2] + G]) // specific force in the watch's axes
    const t = i / sim
    const tremorNow = tremor.a * Math.sin(2 * Math.PI * tremor.f * t)
    const out = f.map((v, j) => (v / G) * 1000 + r.gauss() * 6 * noise + (tremorNow * tremor.dir[j]) / tn)
    x.push(Math.round(out[0]))
    y.push(Math.round(out[1]))
    z.push(Math.round(out[2]))
  }
  return { hz, mv: M.mv, truth, x, y, z, move, period }
}

/** Samples in batches of one second, as the sensor's listener gets them. */
export function batches(set, per = set.hz) {
  const out = []
  for (let i = 0; i < set.x.length; i += per) out.push([set.x.slice(i, i + per), set.y.slice(i, i + per), set.z.slice(i, i + per)])
  return out
}

export { I3 }
