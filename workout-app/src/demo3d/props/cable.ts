/**
 * Cable equipment: single adjustable tower, dual-tower crossover and the
 * seated cable row, plus the attachments (rope, D-handle, V-handle, bar).
 *
 * The cable is always drawn as a straight segment from the pulley rim to the
 * attachment's connection point, which is derived from the hand positions —
 * so it can never detach. For the rope, the carabiner is solved physically:
 * the point on the circle where both rope halves are taut that is closest to
 * the pulley.
 */
import * as THREE from 'three'
import { type V3, add, addScaled, clamp, cross, dist, len, normalize, rejectFrom, scale, sub } from '../rig/math'
import { SIT_DEPTH } from '../rig/proportions'
import type { Anchor, Bounds } from './types'
import { Assembly, type Materials, PartBuilder, type Placement, UNIT_GEOMETRIES, geo, stretchBetween, worldToLocal, worldDirToLocal } from './kit'

export type AttachmentKind = 'rope' | 'd-handle' | 'v-handle' | 'bar' | 'none'

/**
 * Attachment state (WORLD coordinates). Which fields are used depends on the
 * attachment:
 *  - rope:      `left`, `right` — centre of each fist on the rope ends
 *  - d-handle:  `grip` (handle centre), `axis` (handle axis = thumb direction)
 *  - v-handle:  `center` (between the two parallel grips), `up` (grip axis = thumb direction)
 *  - bar:       `center`, `axis` (toward the user's left)
 */
export interface CableState {
  left?: V3
  right?: V3
  grip?: V3
  axis?: V3
  center?: V3
  up?: V3
}

export interface AttachmentConfig {
  kind: AttachmentKind
  /** Bar grip half-width (bar attachment). Default 0.24 (straight cable bar). */
  barHalfWidth?: number
  /** Rope strand length from carabiner to fist. Default 0.30. */
  ropeStrand?: number
}

interface Solved {
  connect: V3
  anchors: Record<string, Anchor>
  issues: string[]
}

/** Pure attachment geometry (local coordinates of the owning assembly). */
function solveAttachment(cfg: AttachmentConfig, s: CableState, pulley: V3): Solved {
  const issues: string[] = []
  switch (cfg.kind) {
    case 'rope': {
      const L = s.left ?? [0.08, 1.2, 0.3]
      const R = s.right ?? [-0.08, 1.2, 0.3]
      const l = cfg.ropeStrand ?? 0.3
      const M = scale(add(L, R), 0.5)
      const e = sub(R, L)
      const D = len(e)
      if (D > 2 * l - 0.005) issues.push(`rope ends ${(D * 100).toFixed(0)} cm apart (max ${(2 * l * 100).toFixed(0)})`)
      const rho = Math.sqrt(Math.max(0, l * l - (D * D) / 4))
      const toP = sub(pulley, M)
      const dir = normalize(D > 1e-6 ? rejectFrom(toP, scale(e, 1 / D)) : toP)
      const C = addScaled(M, dir, rho)
      return {
        connect: C,
        anchors: {
          gripL: { p: L, axis: normalize(sub(C, L)) },
          gripR: { p: R, axis: normalize(sub(C, R)) },
          carabiner: { p: C },
        },
        issues,
      }
    }
    case 'd-handle': {
      const G = s.grip ?? [0, 1.2, 0.3]
      const A = normalize(s.axis ?? [0, 1, 0])
      const apex = addScaled(G, normalize(rejectFrom(sub(pulley, G), A)), 0.115)
      return { connect: apex, anchors: { grip: { p: G, axis: A } }, issues }
    }
    case 'v-handle': {
      const Cv = s.center ?? [0, 0.6, 0.3]
      const U = normalize(s.up ?? [0, 1, 0])
      const T = normalize(rejectFrom(sub(pulley, Cv), U))
      const left = normalize(cross(U, T))
      return {
        connect: addScaled(Cv, T, 0.2),
        anchors: {
          gripL: { p: addScaled(Cv, left, 0.062), axis: U },
          gripR: { p: addScaled(Cv, left, -0.062), axis: U },
          center: { p: Cv, axis: U },
        },
        issues,
      }
    }
    case 'bar': {
      const B = s.center ?? [0, 1.2, 0.3]
      const A = normalize(s.axis ?? [1, 0, 0])
      const hw = cfg.barHalfWidth ?? 0.24
      return {
        connect: addScaled(B, normalize(rejectFrom(sub(pulley, B), A)), 0.075),
        anchors: {
          gripL: { p: addScaled(B, A, hw), axis: A },
          gripR: { p: addScaled(B, A, -hw), axis: A },
          center: { p: B, axis: A },
        },
        issues,
      }
    }
    default:
      return { connect: addScaled(pulley, [0, -1, 0], 0.08), anchors: {}, issues }
  }
}

const UNIT_CYL = UNIT_GEOMETRIES.cylinder

/** Three.js view of an attachment + the cable; everything in the owner's local space. */
function attachmentView(cfg: AttachmentConfig, mats: Materials) {
  const g = new THREE.Group()
  g.name = 'attachment'
  // what the hands hold: one part for the pose stills (still/held), even inside an occluder
  g.userData.attachment = true
  const cable = new THREE.Mesh(UNIT_CYL, mats.cable)
  g.add(cable)
  const parts: Record<string, THREE.Mesh> = {}
  const mk = (name: string, geom: THREE.BufferGeometry, mat: THREE.Material) => {
    const m = new THREE.Mesh(geom, mat)
    m.castShadow = true
    g.add(m)
    parts[name] = m
    return m
  }
  const ring = new THREE.TorusGeometry(0.018, 0.004, 8, 20)
  mk('ring', ring, mats.steel)
  if (cfg.kind === 'rope') {
    mk('strandL', UNIT_CYL, mats.rope)
    mk('strandR', UNIT_CYL, mats.rope)
    mk('tailL', UNIT_CYL, mats.rope)
    mk('tailR', UNIT_CYL, mats.rope)
    const knob = new THREE.CylinderGeometry(0.021, 0.021, 0.03, 20)
    mk('knobL', knob, mats.rubber)
    mk('knobR', knob, mats.rubber)
    mk('bend', new THREE.SphereGeometry(0.014, 14, 10), mats.rope)
  } else if (cfg.kind === 'd-handle') {
    mk('grip', UNIT_CYL, mats.rubber)
    mk('strap1', UNIT_CYL, mats.steel)
    mk('strap2', UNIT_CYL, mats.steel)
  } else if (cfg.kind === 'v-handle') {
    mk('gripL', UNIT_CYL, mats.rubber)
    mk('gripR', UNIT_CYL, mats.rubber)
    mk('armL', UNIT_CYL, mats.chrome)
    mk('armR', UNIT_CYL, mats.chrome)
    mk('bridge', UNIT_CYL, mats.chrome)
  } else if (cfg.kind === 'bar') {
    mk('bar', UNIT_CYL, mats.chrome)
    mk('rgL', UNIT_CYL, mats.rubber)
    mk('rgR', UNIT_CYL, mats.rubber)
    mk('swivel', UNIT_CYL, mats.steel)
  }
  const place = (m: THREE.Mesh, a: V3, b: V3, r: number) => stretchBetween(m, a, b, r)
  const orientRing = (C: V3, dirToPulley: V3) => {
    const r = parts.ring
    r.position.set(...C)
    r.quaternion.setFromUnitVectors(new THREE.Vector3(0, 0, 1), new THREE.Vector3(...normalize(cross(dirToPulley, [1, 0, 0.0001]))))
  }

  /** Update for a state; returns the connection point. */
  return {
    group: g,
    update(s: CableState, pulleyExit: V3, solved: Solved) {
      const C = solved.connect
      place(cable, pulleyExit, C, 0.0032)
      const toP = normalize(sub(pulleyExit, C))
      orientRing(C, toP)
      if (cfg.kind === 'rope') {
        const L = solved.anchors.gripL.p
        const R = solved.anchors.gripR.p
        for (const [k, G] of [
          ['L', L],
          ['R', R],
        ] as const) {
          const d = normalize(sub(G, C))
          place(parts[`strand${k}`], C, G, 0.0125)
          const tailEnd = addScaled(G, d, 0.06)
          place(parts[`tail${k}`], G, tailEnd, 0.0125)
          const knob = parts[`knob${k}`]
          knob.position.set(...addScaled(G, d, 0.075))
          knob.quaternion.setFromUnitVectors(new THREE.Vector3(0, 1, 0), new THREE.Vector3(...d))
        }
        parts.bend.position.set(...C)
      } else if (cfg.kind === 'd-handle') {
        const G = s.grip ?? C
        const A = normalize(s.axis ?? [0, 1, 0])
        const e1 = addScaled(G, A, 0.065)
        const e2 = addScaled(G, A, -0.065)
        place(parts.grip, e1, e2, 0.017)
        place(parts.strap1, e1, C, 0.005)
        place(parts.strap2, e2, C, 0.005)
      } else if (cfg.kind === 'v-handle') {
        const U = solved.anchors.gripL.axis!
        for (const k of ['L', 'R'] as const) {
          const G = solved.anchors[`grip${k}`].p
          place(parts[`grip${k}`], addScaled(G, U, -0.06), addScaled(G, U, 0.06), 0.017)
          place(parts[`arm${k}`], addScaled(G, U, 0.0), C, 0.008)
        }
        place(parts.bridge, solved.anchors.gripL.p, solved.anchors.gripR.p, 0.008)
      } else if (cfg.kind === 'bar') {
        const B = s.center ?? C
        const A = normalize(s.axis ?? [1, 0, 0])
        const hw = (cfg.barHalfWidth ?? 0.24) + 0.07
        place(parts.bar, addScaled(B, A, hw), addScaled(B, A, -hw), 0.014)
        place(parts.rgL, addScaled(B, A, hw - 0.12), addScaled(B, A, hw - 0.005), 0.0165)
        place(parts.rgR, addScaled(B, A, -hw + 0.12), addScaled(B, A, -hw + 0.005), 0.0165)
        place(parts.swivel, B, C, 0.009)
      }
    },
  }
}

/* ───────────────────────── Tower unit (shared) ───────────────────────── */

const WHEEL_R = 0.045

interface TowerOpts {
  pulleyHeight: number
  /** Cable length (m) at which the stack is at rest. */
  restCable: number
  /** Stack travel per metre of cable. */
  ratio: number
}

/** Pulley wheel centre in tower-local space (front of the column at +Z). */
const wheelCentre = (h: number): V3 => [0, h, 0.16]

/** Builds one tower in `parent` (tower-local coordinates), returns its updater. */
function buildTower(parent: THREE.Group, mats: Materials, o: TowerOpts) {
  const b = new PartBuilder()
  // base
  b.add('frame', geo.tube([-0.36, 0.03, -0.6], [0.36, 0.03, -0.6], 0.07, 0.06, [0, 0, 1]))
  b.add('frame', geo.tube([-0.36, 0.03, 0.12], [0.36, 0.03, 0.12], 0.07, 0.06, [0, 0, 1]))
  for (const sx of [-1, 1]) {
    b.add('frame', geo.tube([sx * 0.33, 0.03, -0.62], [sx * 0.33, 0.03, 0.14], 0.07, 0.06, [1, 0, 0]))
    b.add('rubber', geo.box([sx * 0.33, 0.006, -0.6], [0.08, 0.012, 0.07], 0.004))
    b.add('rubber', geo.box([sx * 0.33, 0.006, 0.12], [0.08, 0.012, 0.07], 0.004))
    // stack shroud uprights
    b.add('frame', geo.beam([sx * 0.2, 0.05, -0.52], [sx * 0.2, 2.2, -0.52], 0.06, [1, 0, 0]))
    b.add('frame', geo.beam([sx * 0.2, 0.05, -0.16], [sx * 0.2, 2.2, -0.16], 0.06, [1, 0, 0]))
    b.add('frameLight', geo.box([sx * 0.2, 1.1, -0.34], [0.012, 1.9, 0.3], 0.004))
    // guide rods
    b.add('steel', geo.rod([sx * 0.1, 0.06, -0.34], [sx * 0.1, 2.12, -0.34], 0.011, 14))
  }
  // column + top frame
  b.add('frame', geo.beam([0, 0.05, 0.0], [0, 2.3, 0.0], 0.095, [1, 0, 0]))
  b.add('frame', geo.tube([0, 2.28, 0.04], [0, 2.28, -0.56], 0.1, 0.07, [1, 0, 0]))
  b.add('frame', geo.tube([-0.24, 2.2, -0.34], [0.24, 2.2, -0.34], 0.07, 0.07, [0, 0, 1]))
  // column adjustment holes
  for (let i = 0; i < 24; i++) b.add('rubber', geo.disc([0, 0.25 + i * 0.08, 0.048], [0, 0, 1], 0.009, 0.002, 12))
  // static lower stack plates
  for (let i = 0; i < 8; i++) b.add('stack', geo.box([0, 0.09 + i * 0.042, -0.34], [0.3, 0.038, 0.13], 0.006))
  parent.add(b.build(mats, 'tower'))

  // moving stack top
  const sb = new PartBuilder()
  for (let i = 0; i < 6; i++) sb.add('stack', geo.box([0, 0.09 + (8 + i) * 0.042, -0.34], [0.3, 0.038, 0.13], 0.006))
  sb.add('frameLight', geo.box([0, 0.09 + 14 * 0.042 + 0.012, -0.34], [0.31, 0.02, 0.14], 0.005))
  sb.add('steel', geo.rod([0, 0.09 + 8 * 0.042, -0.34], [0, 0.09 + 14 * 0.042 + 0.5, -0.34], 0.007, 10))
  const stackTop = sb.build(mats, 'stack-top')
  parent.add(stackTop)

  // carriage + swivel pulley
  const carriage = new PartBuilder()
  carriage.add('frameLight', geo.box([0, 0, 0.075], [0.13, 0.16, 0.07], 0.01))
  carriage.add('steel', geo.rod([0, 0.08, 0.06], [0, 0.11, 0.06], 0.008, 10))
  const carr = carriage.build(mats, 'carriage')
  carr.position.set(0, o.pulleyHeight, 0)
  parent.add(carr)
  const swivel = new THREE.Group()
  swivel.position.set(...wheelCentre(o.pulleyHeight))
  const wb = new PartBuilder()
  wb.add('steel', geo.disc([0, 0, 0], [1, 0, 0], WHEEL_R, 0.022, 32))
  wb.add('frame', geo.ring([0, 0, 0], [1, 0, 0], WHEEL_R - 0.002, 0.004, 32))
  for (const sx of [-1, 1]) wb.add('frameLight', geo.box([sx * 0.02, 0.01, -0.02], [0.008, 0.11, 0.1], 0.003))
  wb.add('frameLight', geo.box([0, 0.06, -0.05], [0.05, 0.02, 0.04], 0.004))
  swivel.add(wb.build(mats, 'pulley'))
  parent.add(swivel)

  return {
    /** Rim exit point toward the connection point (tower-local). */
    exit(connect: V3): V3 {
      const W = wheelCentre(o.pulleyHeight)
      return addScaled(W, normalize(sub(connect, W)), WHEEL_R)
    },
    update(connect: V3) {
      const W = wheelCentre(o.pulleyHeight)
      const d = sub(connect, W)
      swivel.rotation.set(0, Math.atan2(d[0], d[2]), 0)
      const cableLen = dist(W, connect)
      stackTop.position.y = clamp((cableLen - o.restCable) * o.ratio, 0, 0.7)
    },
  }
}

/* ───────────────────────── Single cable tower ───────────────────────── */

export interface CableTowerConfig extends Placement {
  /** Pulley height 0.1–2.2 m. */
  pulleyHeight?: number
  attachment?: AttachmentKind
  barHalfWidth?: number
  ropeStrand?: number
  /** Cable length at which the weight stack rests (m). Default 0.3. */
  restCable?: number
}

/**
 * Adjustable single cable tower. LOCAL frame: the pulley faces +Z. To face the
 * tower (pushdowns, rows) give it yaw 180 and stand at −Z of it in world.
 */
export class CableTower extends Assembly<CableState> {
  readonly kind = 'cable-tower'
  readonly initial: CableState = {}
  readonly occluder = true
  readonly pulleyHeight: number
  readonly attachment: AttachmentConfig
  private restCable: number
  constructor(cfg: CableTowerConfig = {}) {
    super(cfg)
    this.pulleyHeight = clamp(cfg.pulleyHeight ?? 1.9, 0.1, 2.2)
    this.attachment = { kind: cfg.attachment ?? 'd-handle', barHalfWidth: cfg.barHalfWidth, ropeStrand: cfg.ropeStrand }
    this.restCable = cfg.restCable ?? 0.3
  }
  /** World position of the pulley wheel centre. */
  get pulley(): V3 {
    return this.w(wheelCentre(this.pulleyHeight))
  }
  private toLocalState(s: CableState): CableState {
    const p = (v?: V3) => (v ? worldToLocal(this, v) : undefined)
    const d = (v?: V3) => (v ? worldDirToLocal(this, v) : undefined)
    return { left: p(s.left), right: p(s.right), grip: p(s.grip), center: p(s.center), axis: d(s.axis), up: d(s.up) }
  }
  private solve(s: CableState) {
    return solveAttachment(this.attachment, this.toLocalState(s), wheelCentre(this.pulleyHeight))
  }
  protected localAnchors(s: CableState): Record<string, Anchor> {
    const sol = this.solve(s)
    return { ...sol.anchors, pulley: { p: wheelCentre(this.pulleyHeight) }, connect: { p: sol.connect } }
  }
  check(s: CableState): string[] {
    const sol = this.solve(s)
    const issues = [...sol.issues]
    if (dist(sol.connect, wheelCentre(this.pulleyHeight)) < 0.06) issues.push('attachment pulled into the pulley')
    return issues
  }
  protected localBounds(): Bounds {
    return { min: [-0.4, 0, -0.62], max: [0.4, 2.35, 0.25] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const tower = buildTower(root, mats, { pulleyHeight: this.pulleyHeight, restCable: this.restCable, ratio: 0.5 })
    const att = attachmentView(this.attachment, mats)
    root.add(att.group)
    return (s: CableState) => {
      const ls = this.toLocalState(s)
      const sol = solveAttachment(this.attachment, ls, wheelCentre(this.pulleyHeight))
      tower.update(sol.connect)
      att.update(ls, tower.exit(sol.connect), sol)
    }
  }
}

/* ───────────────────────── Crossover ───────────────────────── */

export interface CrossoverState {
  left?: CableState
  right?: CableState
}

export interface CrossoverConfig extends Placement {
  /** Half distance between the two towers (pulley to pulley). Default 1.45. */
  halfSpan?: number
  pulleyHeight?: number
  attachment?: AttachmentKind
  restCable?: number
}

/**
 * Dual-tower cable crossover. The user stands at the local origin facing +Z;
 * the LEFT tower is at +X (the user's left), the right tower at −X, both
 * facing the centre. Each side takes its own attachment state.
 */
export class CableCrossover extends Assembly<CrossoverState> {
  readonly kind = 'cable-crossover'
  readonly initial: CrossoverState = {}
  readonly halfSpan: number
  readonly pulleyHeight: number
  readonly attachment: AttachmentConfig
  private restCable: number
  constructor(cfg: CrossoverConfig = {}) {
    super(cfg)
    this.halfSpan = cfg.halfSpan ?? 1.45
    this.pulleyHeight = clamp(cfg.pulleyHeight ?? 1.95, 0.1, 2.2)
    this.attachment = { kind: cfg.attachment ?? 'd-handle' }
    this.restCable = cfg.restCable ?? 0.4
  }
  /** Tower-local → crossover-local for side l (+X, facing −X) / r (−X, facing +X). */
  private towerToLocal(side: 'l' | 'r', p: V3): V3 {
    // l tower: tower +Z points to −X ; r tower: tower +Z points to +X
    const sx = side === 'l' ? 1 : -1
    const ox = sx * (this.halfSpan + wheelCentre(0)[2])
    return [ox - sx * p[2], p[1], sx * p[0]]
  }
  private localToTower(side: 'l' | 'r', p: V3): V3 {
    const sx = side === 'l' ? 1 : -1
    const ox = sx * (this.halfSpan + wheelCentre(0)[2])
    return [sx * p[2], p[1], -sx * (p[0] - ox)]
  }
  private dirLocalToTower(side: 'l' | 'r', d: V3): V3 {
    const sx = side === 'l' ? 1 : -1
    return [sx * d[2], d[1], -sx * d[0]]
  }
  /** World pulley wheel centre of a side. */
  pulley(side: 'l' | 'r'): V3 {
    return this.w(this.towerToLocal(side, wheelCentre(this.pulleyHeight)))
  }
  private sideState(side: 'l' | 'r', s?: CableState): CableState {
    if (!s) return {}
    const p = (v?: V3) => (v ? this.localToTower(side, worldToLocal(this, v)) : undefined)
    const d = (v?: V3) => (v ? this.dirLocalToTower(side, worldDirToLocal(this, v)) : undefined)
    return { left: p(s.left), right: p(s.right), grip: p(s.grip), center: p(s.center), axis: d(s.axis), up: d(s.up) }
  }
  protected localAnchors(s: CrossoverState): Record<string, Anchor> {
    const out: Record<string, Anchor> = {}
    for (const side of ['l', 'r'] as const) {
      const sol = solveAttachment(this.attachment, this.sideState(side, side === 'l' ? s.left : s.right), wheelCentre(this.pulleyHeight))
      for (const [k, a] of Object.entries(sol.anchors)) {
        const name = side === 'l' ? `${k}L` : `${k}R`
        out[name] = {
          p: this.towerToLocal(side, a.p),
          axis: a.axis && (([x, y, z]) => [side === 'l' ? -z : z, y, side === 'l' ? x : -x] as V3)(a.axis),
        }
      }
      out[`pulley${side.toUpperCase()}`] = { p: this.towerToLocal(side, wheelCentre(this.pulleyHeight)) }
    }
    return out
  }
  protected localBounds(): Bounds {
    return { min: [-this.halfSpan - 0.8, 0, -0.45], max: [this.halfSpan + 0.8, 2.35, 0.45] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const units = (['l', 'r'] as const).map((side) => {
      const g = new THREE.Group()
      const sx = side === 'l' ? 1 : -1
      g.position.set(sx * (this.halfSpan + wheelCentre(0)[2]), 0, 0)
      g.rotation.y = sx * -Math.PI / 2
      root.add(g)
      const tower = buildTower(g, mats, { pulleyHeight: this.pulleyHeight, restCable: this.restCable, ratio: 0.5 })
      const att = attachmentView(this.attachment, mats)
      g.add(att.group)
      return { side, tower, att }
    })
    // overhead connecting beam
    const b = new PartBuilder()
    b.add('frame', geo.tube([-this.halfSpan - 0.1, 2.33, 0], [this.halfSpan + 0.1, 2.33, 0], 0.09, 0.07, [0, 0, 1]))
    b.add('chrome', geo.rod([-0.6, 2.25, 0.0], [0.6, 2.25, 0.0], 0.016))
    root.add(b.build(mats, 'crossover-beam'))
    return (s: CrossoverState) => {
      for (const u of units) {
        const ls = this.sideState(u.side, u.side === 'l' ? s.left : s.right)
        const sol = solveAttachment(this.attachment, ls, wheelCentre(this.pulleyHeight))
        u.tower.update(sol.connect)
        u.att.update(ls, u.tower.exit(sol.connect), sol)
      }
    }
  }
}

/* ───────────────────────── Seated cable row ───────────────────────── */

export interface SeatedRowConfig extends Placement {
  seatHeight?: number
  attachment?: 'v-handle' | 'bar'
}

/**
 * Seated cable row: long low seat, angled foot plate, low pulley in front.
 * The user sits facing +Z. `hip` is the fitted hip-centre position.
 */
export class SeatedCableRow extends Assembly<CableState> {
  readonly kind = 'seated-cable-row'
  readonly initial: CableState = {}
  readonly seatHeight: number
  readonly attachment: AttachmentConfig
  readonly pulleyLocal: V3
  readonly hipLocal: V3
  readonly plateCenter: V3
  readonly plateNormal: V3
  constructor(cfg: SeatedRowConfig = {}) {
    super(cfg)
    this.seatHeight = cfg.seatHeight ?? 0.44
    this.attachment = { kind: cfg.attachment ?? 'v-handle', barHalfWidth: 0.24 }
    this.hipLocal = [0, this.seatHeight + SIT_DEPTH, 0]
    this.pulleyLocal = [0, this.seatHeight + 0.2, 1.12]
    // foot plate: inclined 65° from horizontal, facing the user
    const a = 65 * (Math.PI / 180)
    this.plateNormal = [0, Math.cos(a), -Math.sin(a)]
    this.plateCenter = [0, 0.36, 0.86]
  }
  get pulley(): V3 {
    return this.w(this.pulleyLocal)
  }
  /** World plant point on the foot plate for a foot at lateral offset x (+ = left), `up` metres up the plate. */
  footPlant(x: number, up = 0): V3 {
    const upDir = normalize(cross([1, 0, 0], this.plateNormal))
    return this.w(addScaled(add(this.plateCenter, [x, 0, 0]), upDir, up))
  }
  /** World "up the plate" direction (toe direction for flat feet). */
  get plateUp(): V3 {
    return this.wd(normalize(cross([1, 0, 0], this.plateNormal)))
  }
  private toLocalState(s: CableState): CableState {
    const p = (v?: V3) => (v ? worldToLocal(this, v) : undefined)
    const d = (v?: V3) => (v ? worldDirToLocal(this, v) : undefined)
    return { left: p(s.left), right: p(s.right), grip: p(s.grip), center: p(s.center), axis: d(s.axis), up: d(s.up) }
  }
  protected localAnchors(s: CableState): Record<string, Anchor> {
    const sol = solveAttachment(this.attachment, this.toLocalState(s), this.pulleyLocal)
    return {
      ...sol.anchors,
      hip: { p: this.hipLocal },
      seat: { p: [0, this.seatHeight, -0.03], normal: [0, 1, 0] },
      footPlate: { p: this.plateCenter, normal: this.plateNormal },
      pulley: { p: this.pulleyLocal },
    }
  }
  check(s: CableState): string[] {
    return solveAttachment(this.attachment, this.toLocalState(s), this.pulleyLocal).issues
  }
  protected localBounds(): Bounds {
    return { min: [-0.4, 0, -0.75], max: [0.4, 1.95, 1.4] }
  }
  protected buildView(root: THREE.Group, mats: Materials) {
    const b = new PartBuilder()
    const sh = this.seatHeight
    // long base rail
    b.add('frame', geo.tube([0, 0.05, -0.72], [0, 0.05, 1.05], 0.1, 0.07, [1, 0, 0]))
    b.add('frame', geo.tube([-0.3, 0.035, -0.7], [0.3, 0.035, -0.7], 0.07, 0.07, [0, 0, 1]))
    // seat
    b.add('upholstery', geo.pad([0, sh, -0.03], [0, 1, 0], [0, 0, 1], 0.42, 0.32, 0.07))
    b.add('frame', geo.beam([0, 0.08, -0.03], [0, sh - 0.075, -0.03], 0.075, [1, 0, 0]))
    // foot plate + support
    const pc = this.plateCenter
    const up = normalize(cross([1, 0, 0], this.plateNormal))
    b.add('frameLight', geo.pad(pc, this.plateNormal, up, 0.36, 0.5, 0.02))
    b.add('rubber', geo.pad(addScaled(pc, this.plateNormal, 0.003), this.plateNormal, up, 0.3, 0.46, 0.004))
    b.add('frame', geo.beam([0, 0.08, pc[2] + 0.06], addScaled(pc, this.plateNormal, -0.03), 0.06, [1, 0, 0]))
    // front tower with the weight stack
    for (const sx of [-1, 1]) {
      b.add('frame', geo.beam([sx * 0.2, 0.05, 1.2], [sx * 0.2, 1.9, 1.2], 0.065, [1, 0, 0]))
      b.add('steel', geo.rod([sx * 0.1, 0.07, 1.2], [sx * 0.1, 1.82, 1.2], 0.011, 12))
      b.add('frameLight', geo.box([sx * 0.2, 0.95, 1.2], [0.012, 1.7, 0.2], 0.004))
    }
    b.add('frame', geo.tube([-0.3, 1.9, 1.2], [0.3, 1.9, 1.2], 0.08, 0.07, [0, 0, 1]))
    b.add('frame', geo.tube([-0.36, 0.035, 1.25], [0.36, 0.035, 1.25], 0.07, 0.07, [0, 0, 1]))
    for (let i = 0; i < 9; i++) b.add('stack', geo.box([0, 0.09 + i * 0.042, 1.2], [0.3, 0.038, 0.13], 0.006))
    // low pulley housing
    b.add('frameLight', geo.box([0, this.pulleyLocal[1], this.pulleyLocal[2] + 0.04], [0.12, 0.13, 0.1], 0.01))
    b.add('steel', geo.disc(this.pulleyLocal, [1, 0, 0], 0.045, 0.022, 32))
    b.add('frame', geo.beam([0, 0.08, this.pulleyLocal[2] + 0.05], [0, this.pulleyLocal[1] - 0.06, this.pulleyLocal[2] + 0.05], 0.06, [1, 0, 0]))
    root.add(b.build(mats, 'seated-row'))

    const sb = new PartBuilder()
    for (let i = 9; i < 14; i++) sb.add('stack', geo.box([0, 0.09 + i * 0.042, 1.2], [0.3, 0.038, 0.13], 0.006))
    sb.add('frameLight', geo.box([0, 0.09 + 14 * 0.042, 1.2], [0.31, 0.02, 0.14], 0.005))
    const stack = sb.build(mats, 'row-stack')
    root.add(stack)
    const att = attachmentView(this.attachment, mats)
    root.add(att.group)
    const rest = 0.45
    return (s: CableState) => {
      const ls = this.toLocalState(s)
      const sol = solveAttachment(this.attachment, ls, this.pulleyLocal)
      const exit = addScaled(this.pulleyLocal, normalize(sub(sol.connect, this.pulleyLocal)), 0.045)
      att.update(ls, exit, sol)
      stack.position.y = clamp((dist(this.pulleyLocal, sol.connect) - rest) * 0.5, 0, 0.6)
    }
  }
}

