/**
 * Studio staging: camera-following key/rim/fill lights (so the clay figure is
 * flattered from every orbit angle), a generated environment (Lightformers —
 * no network assets), a soft floor disc and contact shadows.
 */
import { useMemo, useRef } from 'react'
import * as THREE from 'three'
import { useFrame, useThree } from '@react-three/fiber'
import { Environment, Lightformer } from '@react-three/drei'
import type { V3 } from '../rig/math'
import { SoftShadow } from './SoftShadow'

/** Rendering tier: 'low' targets mid-range phones (smaller, throttled shadow pass). */
export type RenderQuality = 'high' | 'low'

export interface StageProps {
  /** Floor centre (x, z) and radius. */
  center: V3
  radius: number
  /** Orbit target (lights aim here). */
  target: V3
  background: string
  shadows?: boolean
  quality?: RenderQuality
  /** Geometry is moving (playing): the shadow re-renders on its cadence. */
  animating?: boolean
  /** Changes whenever a still pose changes (scrub, new clip) → one shadow refresh. */
  shadowKey?: unknown
}

function radialAlphaTexture(): THREE.DataTexture {
  const n = 128
  const data = new Uint8Array(n * n * 4)
  for (let y = 0; y < n; y++) {
    for (let x = 0; x < n; x++) {
      const dx = (x + 0.5) / n - 0.5
      const dy = (y + 0.5) / n - 0.5
      const r = Math.min(1, Math.hypot(dx, dy) * 2)
      const a = Math.pow(1 - r, 1.6) * (1 - Math.pow(r, 6))
      const i = (y * n + x) * 4
      data[i] = data[i + 1] = data[i + 2] = Math.round(a * 255)
      data[i + 3] = 255
    }
  }
  const t = new THREE.DataTexture(data, n, n, THREE.RGBAFormat)
  t.needsUpdate = true
  t.magFilter = THREE.LinearFilter
  t.minFilter = THREE.LinearFilter
  return t
}

function luminance(c: string): number {
  if (c === 'transparent') return 0.5
  const col = new THREE.Color(c)
  return 0.2126 * col.r + 0.7152 * col.g + 0.0722 * col.b
}

export function Stage({
  center,
  radius,
  target,
  background,
  shadows = true,
  quality = 'high',
  animating = true,
  shadowKey,
}: StageProps) {
  const key = useRef<THREE.DirectionalLight>(null)
  const rim = useRef<THREE.DirectionalLight>(null)
  const fill = useRef<THREE.DirectionalLight>(null)
  const camera = useThree((s) => s.camera)
  const alphaTex = useMemo(radialAlphaTexture, [])
  const lum = luminance(background)
  const dark = background !== 'transparent' && lum < 0.35
  const floorColor = background === 'transparent' ? '#7d7670' : dark ? '#ffffff' : '#3a332c'
  const floorOpacity = background === 'transparent' ? 0.16 : dark ? 0.06 : 0.09

  const tmp = useMemo(() => ({ f: new THREE.Vector3(), r: new THREE.Vector3(), t: new THREE.Vector3() }), [])
  useFrame(() => {
    // horizontal camera basis
    camera.getWorldDirection(tmp.f)
    tmp.f.y = 0
    if (tmp.f.lengthSq() < 1e-6) tmp.f.set(0, 0, -1)
    tmp.f.normalize()
    tmp.r.set(-tmp.f.z, 0, tmp.f.x) // right = f × up
    tmp.t.set(target[0], target[1], target[2])
    const place = (l: THREE.DirectionalLight | null, x: number, y: number, z: number) => {
      if (!l) return
      // z > 0 = toward the camera
      l.position.set(
        tmp.t.x + tmp.r.x * x - tmp.f.x * z,
        tmp.t.y + y,
        tmp.t.z + tmp.r.z * x - tmp.f.z * z,
      )
      l.target.position.copy(tmp.t)
      l.target.updateMatrixWorld()
    }
    place(key.current, -2.2, 3.2, 2.6)
    place(rim.current, 2.4, 2.2, -3.2)
    place(fill.current, 2.8, 0.6, 1.6)
  }, -2)

  return (
    <>
      <hemisphereLight args={['#fbf7f2', '#a89e92', 0.75]} />
      <directionalLight ref={key} intensity={1.85} color="#fff3e6" />
      <directionalLight ref={rim} intensity={1.35} color="#eef3ff" />
      <directionalLight ref={fill} intensity={0.32} color="#f3eee8" />
      {/* frames=3: re-capture the Lightformers on the first frames after mount (frames=1 can
          capture before the portal children are ready → a darker environment on some loads) */}
      <Environment resolution={128} frames={3} environmentIntensity={0.65}>
        <Lightformer form="rect" intensity={1.4} position={[0, 5, 0]} rotation-x={Math.PI / 2} scale={[8, 8, 1]} />
        <Lightformer form="rect" intensity={0.9} position={[5, 1.6, 2]} scale={[3, 2.5, 1]} target={[0, 1, 0]} />
        <Lightformer form="rect" intensity={0.7} position={[-5, 1.8, -1]} scale={[3, 2.5, 1]} target={[0, 1, 0]} />
        <Lightformer form="rect" intensity={0.45} position={[0, 1.5, -5]} scale={[6, 2, 1]} target={[0, 1, 0]} color="#e6eeff" />
        <Lightformer form="rect" intensity={0.35} position={[0, 1.2, 5]} scale={[6, 2, 1]} target={[0, 1, 0]} color="#fff1e2" />
      </Environment>
      <mesh rotation-x={-Math.PI / 2} position={[center[0], -0.004, center[2]]} renderOrder={-2}>
        <circleGeometry args={[radius, 96]} />
        <meshBasicMaterial
          color={floorColor}
          transparent
          opacity={floorOpacity}
          alphaMap={alphaTex}
          depthWrite={false}
          toneMapped={false}
        />
      </mesh>
      {shadows && (
        <SoftShadow
          position={[center[0], 0.001, center[2]]}
          scale={radius * 2}
          resolution={quality === 'low' ? 256 : 512}
          far={1.7}
          blur={2.4}
          every={quality === 'low' ? 2 : 1}
          smooth
          opacity={dark ? 0.6 : 0.48}
          color="#140f0a"
          animating={animating}
          refresh={shadowKey}
        />
      )}
    </>
  )
}
