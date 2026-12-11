/**
 * Dev fit-check clips: one per equipment assembly, moving the machine through
 * its range with the mannequin attached to the exposed anchors. They are NOT
 * production exercise clips (not in the registry), but they are validated in
 * CI and double as short authoring examples. View with
 * /dev-demo.html?clip=dev-leg-press (the harness registers them).
 */
import {
  AbCrunch,
  Barbell,
  Bench,
  CableCrossover,
  DipStation,
  Dumbbell,
  FloorMat,
  HipMachine,
  Hyperextension,
  LegPress,
  LyingLegCurl,
  PecDeck,
  PreacherBench,
  PullUpBar,
  SeatedCableRow,
  SeatedLegCurl,
  SquatRack,
} from '../props'
import { type ArmSpec, type PoseSpec, type Side, solvePose } from '../rig/pose'
import { FOREARM, HIP_HALF_WIDTH, UPPER_ARM } from '../rig/proportions'
import { type V3, add, addScaled, hold, mix, normalize, restOn, rotateAxis, scale, sub, thumbOnBar } from '../clips/helpers'
import { rep } from '../clips/timing'
import { type AnyClip, defineClip } from '../clips/types'

const UP: V3 = [0, 1, 0]
const per = <T,>(f: (s: Side, sx: number) => T) => ({ l: f('l', 1), r: f('r', -1) })
const cam = (az: number, el = 12) => ({ azimuthDeg: az, elevationDeg: el })
const crossedArms: ArmSpec = { fk: { flex: 32, abduct: 18, rotate: 78, elbow: 125 }, hand: 'relaxed' }

/* ── leg press ── */
const press = new LegPress()
const pressRep = rep({ eccentric: 2, bottomPause: 0.3, concentric: 1.1, topPause: 0.4 })
const devLegPress = defineClip({
  id: 'dev-leg-press',
  title: 'DEV · 45° leg press',
  durationSec: pressRep.durationSec,
  camera: cam(80, 14),
  phases: pressRep.phases,
  muscles: { primary: ['quads', 'glutes'], secondary: ['adductors', 'hamstrings'] },
  props: { press },
  contacts: [
    { landmark: 'sitBones', prop: 'press', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'press', anchor: 'backrest', mode: 'surface' },
    { landmark: 'lSole', prop: 'press', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'rSole', prop: 'press', anchor: 'footPlate', mode: 'surface' },
    { landmark: 'lGrip', prop: 'press', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'press', anchor: 'handleR' },
  ],
  frame(t) {
    const travel = 1 - pressRep.progress(t)
    const plate = press.footPlate(travel)
    const a = press.anchors({ travel })
    return {
      pose: {
        root: { pos: press.hip, pitch: -press.recline },
        neck: { flex: 30 },
        legs: per((_, sx) => ({ plant: press.plant(travel, sx * 0.15, 0.12), normal: plate.normal, toe: rotateAxis(plate.axis!, plate.normal!, sx * 0.25) })),
        arms: per((s) => hold(s === 'l' ? a.handleL : a.handleR, s, { pole: [0.6, 0, -1], poleSpace: 'body' })),
      },
      props: { press: { travel } },
      effort: pressRep.effort(t),
    }
  },
})

/* ── seated leg curl ── */
const sCurl = new SeatedLegCurl()
const curlRep = rep({ first: 'concentric', concentric: 1.1, bottomPause: 0.4, eccentric: 2, topPause: 0.3, labels: { concentric: 'curl', eccentric: 'extend' } })
const curlHandles = sCurl.anchors({ lever: 0 })
const devSeatedCurl = defineClip({
  id: 'dev-seated-leg-curl',
  title: 'DEV · seated leg curl',
  durationSec: curlRep.durationSec,
  camera: cam(70),
  phases: curlRep.phases,
  muscles: { primary: ['hamstrings'], secondary: ['calves'] },
  props: { m: sCurl },
  contacts: [
    { landmark: 'lCalfBack', prop: 'm', anchor: 'calfPadL', tolerance: 0.02 },
    { landmark: 'rCalfBack', prop: 'm', anchor: 'calfPadR', tolerance: 0.02 },
    { landmark: 'lThighFront', prop: 'm', anchor: 'thighPadL', tolerance: 0.02 },
    { landmark: 'sitBones', prop: 'm', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'm', anchor: 'backrest', mode: 'surface' },
  ],
  frame(t) {
    const lever = mix(6, 95, curlRep.progress(t))
    return {
      pose: {
        root: { pos: sCurl.hip, pitch: -sCurl.recline },
        neck: { flex: 18 },
        legs: per((_, sx) => ({ ankle: sCurl.ankleAt(lever, sx * HIP_HALF_WIDTH), pole: UP, ankleFlex: 8 })),
        arms: per((s) => hold(s === 'l' ? curlHandles.handleL : curlHandles.handleR, s, { thumb: [0, 1, 1], pole: [0.4, -0.2, -1], poleSpace: 'body' })),
      },
      props: { m: { lever } },
      effort: curlRep.effort(t),
    }
  },
})

/* ── lying leg curl ── */
const lCurl = new LyingLegCurl()
const lyingHandles = lCurl.anchors({ lever: 0 })
const devLyingCurl = defineClip({
  id: 'dev-lying-leg-curl',
  title: 'DEV · lying leg curl',
  durationSec: curlRep.durationSec,
  camera: cam(75, 16),
  phases: curlRep.phases,
  muscles: { primary: ['hamstrings'], secondary: ['calves'] },
  props: { m: lCurl },
  contacts: [
    { landmark: 'lCalfBack', prop: 'm', anchor: 'calfPadL', tolerance: 0.02 },
    { landmark: 'rCalfBack', prop: 'm', anchor: 'calfPadR', tolerance: 0.02 },
    { landmark: 'chest', prop: 'm', anchor: 'chestPad', mode: 'surface' },
    { landmark: 'lGrip', prop: 'm', anchor: 'handleL' },
  ],
  frame(t) {
    const lever = mix(4, 112, curlRep.progress(t))
    return {
      pose: {
        root: { pos: lCurl.hip, forward: [0, -1, 0], up: [0, 0, 1] },
        neck: { flex: -28 },
        legs: per((_, sx) => ({ ankle: lCurl.ankleAt(lever, sx * HIP_HALF_WIDTH), pole: [0, -1, 0], ankleFlex: 4 })),
        arms: per((s) => hold(s === 'l' ? lyingHandles.handleL : lyingHandles.handleR, s, { thumb: 'in', pole: [0.35, 0, 1], poleSpace: 'body' })),
      },
      props: { m: { lever } },
      effort: curlRep.effort(t),
    }
  },
})

/* ── pec deck ── */
const deck = new PecDeck()
const flyRep = rep({ first: 'concentric', concentric: 1.1, bottomPause: 0.4, eccentric: 2, topPause: 0.3, labels: { concentric: 'in', eccentric: 'out' } })
const devPecDeck = defineClip({
  id: 'dev-pec-deck',
  title: 'DEV · pec deck',
  durationSec: flyRep.durationSec,
  camera: cam(30, 18),
  phases: flyRep.phases,
  muscles: { primary: ['chest'], secondary: ['front-delts'] },
  props: { deck },
  contacts: [
    { landmark: 'lGrip', prop: 'deck', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'deck', anchor: 'handleR' },
    { landmark: 'sitBones', prop: 'deck', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'deck', anchor: 'backrest', mode: 'surface' },
  ],
  frame(t) {
    const angle = mix(12, 100, flyRep.progress(t))
    const a = deck.anchors({ angle })
    return {
      pose: {
        root: { pos: deck.hip, pitch: -6 },
        neck: { flex: 6 },
        legs: per((_, sx) => ({ plant: [sx * 0.17, 0, deck.hip[2] + 0.45] as V3, toe: [sx * 0.2, 0, 1] as V3 })),
        arms: per((s) => hold(s === 'l' ? a.handleL : a.handleR, s, { thumb: UP, pole: [0.7, -0.7, -0.15], poleSpace: 'body' })),
      },
      props: { deck: { angle } },
      effort: flyRep.effort(t),
    }
  },
})

/* ── hip abduction ── */
const abd = new HipMachine({ mode: 'abduction' })
const abdHandles = abd.anchors({ spread: 0 })
const devHipAbduction = defineClip({
  id: 'dev-hip-abduction',
  title: 'DEV · hip abduction machine',
  durationSec: flyRep.durationSec,
  camera: cam(20, 25),
  phases: flyRep.phases,
  muscles: { primary: ['abductors'], secondary: ['glutes'] },
  props: { abd },
  contacts: [
    { landmark: 'sitBones', prop: 'abd', anchor: 'seat', mode: 'surface' },
    { landmark: 'upperBack', prop: 'abd', anchor: 'backrest', mode: 'surface' },
  ],
  frame(t) {
    const spread = mix(2, 38, flyRep.progress(t))
    return {
      pose: {
        root: { pos: abd.hip, pitch: -12 },
        neck: { flex: 12 },
        legs: per((s) => ({ plant: abd.plant(s, spread), toe: abd.toe(s, spread), poleTarget: add(abd.knee(s, spread), [0, 0.1, 0]) })),
        arms: per((s) => hold(s === 'l' ? abdHandles.handleL : abdHandles.handleR, s, { thumb: [0, 1, 1], pole: [0.4, -0.2, -1], poleSpace: 'body' })),
      },
      props: { abd: { spread } },
      effort: flyRep.effort(t),
    }
  },
})

/* ── ab crunch machine ── */
const crunchM = new AbCrunch()
const devAbCrunch = defineClip({
  id: 'dev-ab-crunch',
  title: 'DEV · ab crunch machine',
  durationSec: flyRep.durationSec,
  camera: cam(75),
  phases: flyRep.phases,
  muscles: { primary: ['abs'], secondary: ['obliques'] },
  props: { m: crunchM },
  contacts: [
    { landmark: 'lGrip', prop: 'm', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'm', anchor: 'handleR' },
    { landmark: 'sitBones', prop: 'm', anchor: 'seat', mode: 'surface' },
  ],
  frame(t) {
    const flex = mix(0, 40, flyRep.progress(t))
    const h = crunchM.handles(flex)
    return {
      pose: {
        root: { pos: crunchM.hip },
        spine: { flex },
        neck: { flex: 10 },
        legs: per((_, sx) => ({ plant: crunchM.w([sx * 0.11, 0, 0.5]), toe: [0, 0, 1] as V3 })),
        arms: per((s) => hold(s === 'l' ? h.l : h.r, s, { pole: [0.4, -0.5, 0.6], poleSpace: 'body' })),
      },
      props: { m: { flex } },
      effort: flyRep.effort(t),
    }
  },
})

/* ── seated cable row (V-handle) ── */
const row = new SeatedCableRow()
const rowRep = rep({ first: 'concentric', concentric: 1.1, bottomPause: 0.45, eccentric: 2, topPause: 0.3, labels: { concentric: 'pull', eccentric: 'forward' } })
const devSeatedRow = defineClip({
  id: 'dev-seated-cable-row',
  title: 'DEV · seated cable row',
  durationSec: rowRep.durationSec,
  camera: cam(70, 14),
  phases: rowRep.phases,
  muscles: { primary: ['upper-back', 'lats'], secondary: ['biceps', 'rear-delts'] },
  props: { row },
  contacts: [
    { landmark: 'lGrip', prop: 'row', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'row', anchor: 'gripR' },
    { landmark: 'sitBones', prop: 'row', anchor: 'seat', mode: 'surface', tolerance: 0.03 },
    { landmark: 'lSole', prop: 'row', anchor: 'footPlate', mode: 'surface' },
  ],
  frame(t) {
    const p = rowRep.progress(t)
    const hip = row.w(row.hipLocal)
    const center: V3 = [0, hip[1] + mix(0.2, 0.17, p), hip[2] + mix(0.66, 0.2, p)]
    const a = row.anchors({ center, up: UP })
    const sc = { protraction: mix(0.7, -0.9, p), elevation: -0.2 }
    return {
      pose: {
        root: { pos: hip, pitch: mix(12, -4, p) },
        spine: { flex: mix(8, -2, p) },
        neck: { flex: mix(10, 2, p) },
        scapula: { l: sc, r: sc },
        legs: per((_, sx) => ({ plant: row.footPlant(sx * 0.12, 0.05), normal: row.wd(row.plateNormal), toe: row.plateUp })),
        arms: per((s) => hold(s === 'l' ? a.gripL : a.gripR, s, { pole: [0.25, -0.6, -1], poleSpace: 'body' })),
      },
      props: { row: { center, up: UP } },
      effort: rowRep.effort(t),
    }
  },
})

/* ── preacher curl (straight bar) ── */
const preacher = new PreacherBench()
const pBar = new Barbell({ plates: [5], gripHalfWidth: 0.2 })
const devPreacher = defineClip({
  id: 'dev-preacher-curl',
  title: 'DEV · preacher curl',
  durationSec: curlRep.durationSec,
  camera: cam(70, 16),
  phases: curlRep.phases,
  muscles: { primary: ['biceps'], secondary: ['brachialis', 'forearms'] },
  props: { bench: preacher, bar: pBar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
    { landmark: 'lUpperArmBack', prop: 'bench', anchor: 'armPad', mode: 'surface', tolerance: 0.025 },
  ],
  frame(t) {
    const phi = mix(12, 128, curlRep.progress(t)) * (Math.PI / 180)
    const ad = preacher.wd(preacher.armDir)
    const n = preacher.wd(preacher.padNormal)
    const sh = per((s) => preacher.w(preacher.shoulderLocal[s]))
    const fDir = add(scale(ad, Math.cos(phi)), scale(n, Math.sin(phi)))
    const aDir = add(scale(ad, -Math.sin(phi)), scale(n, Math.cos(phi)))
    const elbowMid = scale(add(addScaled(sh.l, ad, UPPER_ARM), addScaled(sh.r, ad, UPPER_ARM)), 0.5)
    const center = addScaled(addScaled(elbowMid, fDir, FOREARM + 0.082), aDir, 0.03)
    const a = pBar.anchors({ center })
    return {
      pose: {
        root: { pos: preacher.w(preacher.hipLocal), pitch: 6 },
        neck: { flex: 14 },
        legs: per((_, sx) => ({ plant: preacher.w([sx * 0.2, 0, 0.32]), toe: [sx * 0.25, 0, 1] as V3 })),
        arms: per((s) => hold(s === 'l' ? a.gripL : a.gripR, s, { thumb: 'out', pole: scale(n, -1) })),
      },
      props: { bar: { center } },
      effort: curlRep.effort(t),
    }
  },
})

/* ── 45° back extension ── */
const hyper = new Hyperextension()
const hyperRep = rep({ eccentric: 2, bottomPause: 0.3, concentric: 1.2, topPause: 0.5 })
const hA = hyper.anchors({})
const devHyper = defineClip({
  id: 'dev-hyperextension',
  title: 'DEV · 45° back extension',
  durationSec: hyperRep.durationSec,
  camera: cam(85, 10),
  phases: hyperRep.phases,
  muscles: { primary: ['lower-back', 'glutes'], secondary: ['hamstrings'] },
  props: { hyper },
  contacts: [
    { landmark: 'lUpperThigh', prop: 'hyper', anchor: 'hipPad', mode: 'surface' },
    { landmark: 'rUpperThigh', prop: 'hyper', anchor: 'hipPad', mode: 'surface' },
    { landmark: 'lSole', prop: 'hyper', anchor: 'plantL', tolerance: 0.02 },
    { landmark: 'rSole', prop: 'hyper', anchor: 'plantR', tolerance: 0.02 },
  ],
  frame(t) {
    const p = hyperRep.progress(t)
    const th = mix(0, 58, p) * (Math.PI / 180)
    const up = hA.hip.axis!
    const fw = hA.hip.normal!
    const x: V3 = normalize([1, 0, 0])
    return {
      pose: {
        root: { pos: hA.hip.p, up: rotateAxis(up, x, th), forward: rotateAxis(fw, x, th) },
        spine: { flex: mix(-4, 12, p) },
        neck: { flex: mix(-6, 8, p) },
        legs: { l: { plant: hA.plantL.p, normal: up, toe: fw }, r: { plant: hA.plantR.p, normal: up, toe: fw } },
        arms: { l: crossedArms, r: crossedArms },
      },
      effort: hyperRep.effort(t),
    }
  },
})

/* ── dips ── */
const dip = new DipStation()
const dA = dip.anchors({})
const devDips = defineClip({
  id: 'dev-dips',
  title: 'DEV · parallel-bar dips',
  durationSec: pressRep.durationSec,
  camera: cam(65, 8),
  phases: pressRep.phases,
  muscles: { primary: ['chest', 'triceps'], secondary: ['front-delts'] },
  props: { dip },
  contacts: [
    { landmark: 'lGrip', prop: 'dip', anchor: 'handleL' },
    { landmark: 'rGrip', prop: 'dip', anchor: 'handleR' },
  ],
  frame(t) {
    const p = pressRep.progress(t)
    const hy = dA.handleL.p[1]
    return {
      pose: {
        root: { pos: [0, hy + mix(0.135, -0.13, p), mix(-0.07, -0.02, p)], pitch: mix(12, 24, p) },
        spine: { flex: 6 },
        neck: { flex: 8 },
        scapula: { l: { elevation: mix(-0.4, 0.3, p) }, r: { elevation: mix(-0.4, 0.3, p) } },
        legs: { l: { fk: { flex: 8, knee: 85 } }, r: { fk: { flex: 2, knee: 80 } } },
        arms: per((s) => hold(s === 'l' ? dA.handleL : dA.handleR, s, { thumb: [0, 0, 1], pole: [0.25, 0, -1], poleSpace: 'body' })),
      },
      effort: pressRep.effort(t),
    }
  },
})

/* ── pull-ups ── */
const pull = new PullUpBar()
const pA = pull.anchors({})
const pullRep = rep({ first: 'concentric', concentric: 1.2, bottomPause: 0.4, eccentric: 2, topPause: 0.4, labels: { concentric: 'up', eccentric: 'down' } })
const devPullUp = defineClip({
  id: 'dev-pull-up',
  title: 'DEV · pull-up',
  durationSec: pullRep.durationSec,
  camera: cam(35, 6),
  phases: pullRep.phases,
  muscles: { primary: ['lats'], secondary: ['biceps', 'upper-back', 'rear-delts'] },
  props: { pull },
  contacts: [
    { landmark: 'lGrip', prop: 'pull', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'pull', anchor: 'gripR' },
  ],
  frame(t) {
    const p = pullRep.progress(t)
    const by = pull.height
    const sc = { elevation: mix(0.85, -0.6, p), protraction: mix(0.2, -0.6, p) }
    return {
      pose: {
        root: { pos: [0, by - mix(1.15, 0.66, p), mix(-0.02, -0.07, p)], pitch: mix(0, -12, p) },
        spine: { flex: mix(0, -6, p) },
        neck: { flex: mix(0, -12, p) },
        scapula: { l: sc, r: sc },
        legs: { l: { fk: { flex: 12, knee: 35 } }, r: { fk: { flex: 18, knee: 45 } } },
        arms: per((s) => hold(s === 'l' ? pA.gripL : pA.gripR, s, { thumb: 'in', pole: [1, -0.3, 0.35], poleSpace: 'body' })),
      },
      effort: pullRep.effort(t),
    }
  },
})

/* ── cable crossover fly ── */
const cross = new CableCrossover({ pulleyHeight: 1.9, attachment: 'd-handle' })
const devCrossover = defineClip({
  id: 'dev-cable-crossover',
  title: 'DEV · cable crossover fly',
  durationSec: flyRep.durationSec,
  camera: cam(25, 14),
  phases: flyRep.phases,
  muscles: { primary: ['chest'], secondary: ['front-delts'] },
  props: { cross },
  contacts: [
    { landmark: 'lGrip', prop: 'cross', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'cross', anchor: 'gripR' },
  ],
  frame(t) {
    const p = flyRep.progress(t)
    const base: PoseSpec = {
      root: { pos: [0, 0.925, -0.05], pitch: 14 },
      neck: { flex: 6 },
      legs: { l: { plant: [0.14, 0, 0.12], toe: [0.15, 0, 1] }, r: { plant: [-0.16, 0, -0.18], toe: [-0.15, 0, 1], heelLift: 18 } },
    }
    const s0 = solvePose(base)
    const grip = (side: Side): V3 => {
      const sx = side === 'l' ? 1 : -1
      const sh = side === 'l' ? s0.joints.lShoulder : s0.joints.rShoulder
      const ang = mix(-8, 88, p) * (Math.PI / 180)
      // arc in front of the chest, slightly downward at the end
      return add(sh, [sx * (0.58 * Math.cos(ang) - 0.17 * Math.sin(ang)), mix(-0.05, -0.28, p), 0.56 * Math.sin(ang)])
    }
    const axis = normalize([0, 0.8, 0.6])
    const state = { left: { grip: grip('l'), axis }, right: { grip: grip('r'), axis } }
    const a = cross.anchors(state)
    return {
      pose: { ...base, arms: per((s) => hold(s === 'l' ? a.gripL : a.gripR, s, { thumb: UP, pole: [0.7, -0.5, -0.5], poleSpace: 'body' })) },
      props: { cross: state },
      effort: flyRep.effort(t),
    }
  },
})

/* ── dumbbell curl (FK arms drive the dumbbells) ── */
const dbL = new Dumbbell()
const dbR = new Dumbbell()
const devDbCurl = defineClip({
  id: 'dev-dumbbell-curl',
  title: 'DEV · dumbbell curl',
  durationSec: curlRep.durationSec,
  camera: cam(35, 8),
  phases: curlRep.phases,
  muscles: { primary: ['biceps'], secondary: ['brachialis', 'forearms'] },
  props: { dbL, dbR },
  contacts: [
    { landmark: 'lGrip', prop: 'dbL', anchor: 'grip' },
    { landmark: 'rGrip', prop: 'dbR', anchor: 'grip' },
  ],
  frame(t) {
    const p = curlRep.progress(t)
    const arm: ArmSpec = { fk: { flex: mix(2, 10, p), abduct: 8, elbow: mix(8, 135, p) }, pronation: mix(-60, -88, p), hand: 'grip' }
    const pose: PoseSpec = { root: { pos: [0, 0.935, 0] }, neck: { flex: 6 }, legs: { l: { plant: [0.12, 0, 0], toe: [0.15, 0, 1] }, r: { plant: [-0.12, 0, 0], toe: [-0.15, 0, 1] } }, arms: { l: arm, r: arm } }
    const s = solvePose(pose)
    const thumb = (side: Side) => (side === 'l' ? scale(s.frames.lHand.x, -1) : s.frames.rHand.x)
    return {
      pose,
      props: { dbL: { center: s.joints.lGrip, axis: thumb('l') }, dbR: { center: s.joints.rGrip, axis: thumb('r') } },
      effort: curlRep.effort(t),
    }
  },
})

/* ── floor crunch on a mat ── */
const mat = new FloorMat({ position: [0, 0, 0.1] })
const matTop: V3 = [0, 0.012, 0]
const crunchBase = restOn(
  { root: { pos: [0, 0.2, 0.15], forward: UP, up: [0, 0, -1] } },
  ['sacrum', 'upperBack'],
  matTop,
  UP,
)
const devFloorCrunch = defineClip({
  id: 'dev-floor-crunch',
  title: 'DEV · crunch on a mat',
  durationSec: flyRep.durationSec,
  camera: cam(80, 14),
  phases: flyRep.phases,
  muscles: { primary: ['abs'], secondary: ['obliques'] },
  props: { mat },
  contacts: [{ landmark: 'sacrum', prop: 'mat', anchor: 'top', mode: 'surface' }],
  frame(t) {
    const p = flyRep.progress(t)
    const hip = crunchBase.root.pos
    return {
      pose: {
        ...crunchBase,
        spine: { flex: mix(0, 34, p), lumbar: { flex: mix(0, -6, p) } },
        neck: { flex: mix(8, 20, p) },
        legs: per((_, sx) => ({ plant: [sx * 0.12, 0.012, hip[2] + 0.42] as V3, toe: [0, 0, 1] as V3 })),
        arms: { l: crossedArms, r: crossedArms },
      },
      effort: flyRep.effort(t),
    }
  },
})

/* ── decline bench (flat bench raised on plates) ── */
const decl = new Bench({ raisePlates: 3 })
const declBar = new Barbell({ plates: [20], gripHalfWidth: 0.43 })
const declBase = restOn(
  { root: { pos: addScaled(decl.padPoint(-0.06), decl.padNormal(), 0.12), forward: decl.padNormal(), up: decl.headward }, spine: { flex: -10 } },
  ['sacrum', 'upperBack'],
  decl.padPoint(0.3),
  decl.padNormal(),
)
const declSolved = solvePose(declBase)
const declBottom = addScaled(solvePoseLandmarkChest(), decl.padNormal(), 0.02)
const declTop = addScaled(scale(add(declSolved.joints.lShoulder, declSolved.joints.rShoulder), 0.5), decl.padNormal(), 0.6)
function solvePoseLandmarkChest(): V3 {
  const s = declSolved
  const c = s.frames.thorax
  return add(c.o, add(scale(c.y, 0.11), scale(c.z, 0.17)))
}
const devDecline = defineClip({
  id: 'dev-decline-bench',
  title: 'DEV · decline press (bench on plates)',
  durationSec: pressRep.durationSec,
  camera: cam(60, 16),
  phases: pressRep.phases,
  muscles: { primary: ['chest'], secondary: ['triceps', 'front-delts'] },
  props: { bench: decl, bar: declBar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
    { landmark: 'upperBack', prop: 'bench', anchor: 'backPad', mode: 'surface' },
  ],
  frame(t) {
    const p = pressRep.progress(t)
    const c = add(declTop, scale(sub(declBottom, declTop), p))
    const a = declBar.anchors({ center: c })
    const hip = declSolved.joints.pelvis
    return {
      pose: {
        ...declBase,
        legs: per((_, sx) => ({ plant: [sx * 0.34, 0, hip[2] + 0.45] as V3, toe: [sx * 0.42, 0, 1] as V3 })),
        arms: per((s, sx) => ({ ...hold(s === 'l' ? a.gripL : a.gripR, s, { thumb: thumbOnBar([1, 0, 0], s, 'in') }), wristFlex: -12, poleTarget: add((s === 'l' ? a.gripL : a.gripR).p, [sx * 0.02, -0.55, 0.06]) })),
      },
      props: { bar: { center: c } },
      effort: pressRep.effort(t),
    }
  },
})

/* ── high-bar back squat in a power rack ── */
const rack = new SquatRack()
const sqBar = new Barbell({ plates: [20, 20], gripHalfWidth: 0.47 })
const sqRep = rep({ eccentric: 2.0, bottomPause: 0.2, concentric: 1.25, topPause: 0.6 })
/** Bar on the upper traps, thorax-local (high-bar shelf). */
const BAR_ON_BACK: V3 = [0, 0.29, -0.075]
function squatTrunk(p: number): PoseSpec {
  return {
    root: { pos: [0, mix(0.928, 0.575, p), mix(-0.03, -0.245, p)], pitch: mix(9, 41, p) },
    spine: { flex: mix(-3, -6, p) },
    neck: { flex: mix(-6, -26, p) },
    scapula: { l: { protraction: -0.8, elevation: 0.15 }, r: { protraction: -0.8, elevation: 0.15 } },
  }
}
const barAt = (p: number): V3 => {
  const th = solvePose(squatTrunk(p)).frames.thorax
  return add(th.o, add(add(scale(th.x, BAR_ON_BACK[0]), scale(th.y, BAR_ON_BACK[1])), scale(th.z, BAR_ON_BACK[2])))
}
// feet under the bar's average line (mid-foot ≈ 7 cm ahead of the ankle)
const SQ_FOOT_Z = (barAt(0)[2] + barAt(1)[2]) / 2 - 0.07
const devSquat = defineClip({
  id: 'dev-back-squat',
  title: 'DEV · back squat (power rack)',
  durationSec: sqRep.durationSec,
  camera: cam(55, 10),
  phases: sqRep.phases,
  muscles: { primary: ['quads', 'glutes'], secondary: ['adductors', 'lower-back', 'hamstrings'] },
  props: { rack, bar: sqBar },
  contacts: [
    { landmark: 'lGrip', prop: 'bar', anchor: 'gripL' },
    { landmark: 'rGrip', prop: 'bar', anchor: 'gripR' },
  ],
  frame(t) {
    const p = sqRep.progress(t)
    const c = barAt(p)
    const a = sqBar.anchors({ center: c })
    return {
      pose: {
        ...squatTrunk(p),
        legs: per((_, sx) => ({ plant: [sx * 0.19, 0, SQ_FOOT_Z] as V3, toe: [sx * 0.45, 0, 1] as V3 })),
        arms: per((s) => hold(s === 'l' ? a.gripL : a.gripR, s, { thumb: 'in', pole: [0.3, -1, -0.6], poleSpace: 'body', wristFlex: -10 })),
      },
      props: { bar: { center: c } },
      effort: sqRep.effort(t),
    }
  },
})

export const DEV_CLIPS: AnyClip[] = [
  devSquat,
  devLegPress,
  devSeatedCurl,
  devLyingCurl,
  devPecDeck,
  devHipAbduction,
  devAbCrunch,
  devSeatedRow,
  devPreacher,
  devHyper,
  devDips,
  devPullUp,
  devCrossover,
  devDbCurl,
  devFloorCrunch,
  devDecline,
]

