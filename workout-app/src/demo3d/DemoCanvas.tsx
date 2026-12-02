/**
 * <DemoCanvas> — the embeddable 3D exercise viewer.
 *
 *   const DemoCanvas = lazy(() => import('@/demo3d/DemoCanvas'))
 *   <DemoCanvas clipId="barbell-bench-press" playing speed={1} cameraPreset="three-quarter" />
 *
 * Renders on demand: the loop runs only while playing, while the camera is
 * animating / being dragged, or while highlight fades run — and never while the
 * document is hidden.
 */
import { type CSSProperties, type ReactNode, useEffect, useMemo } from 'react'
import * as THREE from 'three'
import { Canvas, useThree } from '@react-three/fiber'
import type { ClipPhase } from './clips/types'
import { getClip } from './clips/registry'
import { clipBounds } from './clips/evaluate'
import type { EvaluatedFrame } from './clips/evaluate'
import type { MuscleHighlight } from './rig/mannequin-view'
import { DEFAULT_ACCENT, DEFAULT_BODY_COLOR } from './rig/mannequin-view'
import { ClipScene } from './scene/ClipScene'
import { CameraRig } from './scene/CameraRig'
import { Stage } from './scene/Stage'
import { boundsCenter, presetAngles, type CameraPreset, type ViewAngles } from './scene/fit'

export type { CameraPreset } from './scene/fit'
export type { MuscleHighlight } from './rig/mannequin-view'

export interface DemoCanvasProps {
  clipId: string
  playing?: boolean
  /** Playback speed multiplier, clamped to 0.25–1.5. */
  speed?: number
  /** Freeze at normalised time 0..1 (scrubbing). Overrides playback. */
  t?: number
  cameraPreset?: CameraPreset
  highlight?: MuscleHighlight
  accent?: string
  bodyColor?: string
  /** 'transparent' (default) or a CSS colour. */
  background?: 'transparent' | string
  onPhase?: (phase: ClipPhase, index: number) => void
  className?: string
  style?: CSSProperties
  /** Advanced: explicit view angles (overrides cameraPreset). */
  view?: ViewAngles
  /** Advanced: explicit orbit target / distance (close-ups, dev tools). */
  cameraTarget?: [number, number, number]
  cameraDistance?: number
  /** Advanced: snap camera changes instead of animating them. */
  instantCamera?: boolean
  /** Advanced: allow orbit interaction (default true). */
  interactive?: boolean
  /** Advanced: keep the drawing buffer (screenshots). */
  preserveDrawingBuffer?: boolean
  /** Advanced: called after every clip evaluation. */
  onEvaluate?: (e: EvaluatedFrame) => void
  /** Advanced: called once the scene has rendered a few frames. */
  onReady?: () => void
  /** Advanced: extra R3F children rendered inside the canvas (dev tools). */
  children?: ReactNode
}

function ReadySignal({ onReady }: { onReady?: () => void }) {
  const invalidate = useThree((s) => s.invalidate)
  useEffect(() => {
    if (!onReady) return
    let n = 0
    let raf = 0
    const step = () => {
      invalidate()
      if (++n >= 4) onReady()
      else raf = requestAnimationFrame(step)
    }
    raf = requestAnimationFrame(step)
    return () => cancelAnimationFrame(raf)
  }, [onReady, invalidate])
  return null
}

export function DemoCanvas({
  clipId,
  playing = true,
  speed = 1,
  t,
  cameraPreset = 'three-quarter',
  highlight,
  accent = DEFAULT_ACCENT,
  bodyColor = DEFAULT_BODY_COLOR,
  background = 'transparent',
  onPhase,
  className,
  style,
  view,
  cameraTarget,
  cameraDistance,
  instantCamera,
  interactive = true,
  preserveDrawingBuffer,
  onEvaluate,
  onReady,
  children,
}: DemoCanvasProps) {
  const clip = getClip(clipId)
  const bounds = useMemo(() => (clip ? clipBounds(clip, 12, clip.camera.fit !== 'figure') : null), [clip])
  const figureBounds = useMemo(() => (clip ? clipBounds(clip, 8, false) : null), [clip])
  const sp = Math.min(1.5, Math.max(0.25, speed))

  if (!clip || !bounds || !figureBounds) {
    return <div className={className} style={style} data-demo-missing={clipId} />
  }
  const hero: ViewAngles = { azimuthDeg: clip.camera.azimuthDeg, elevationDeg: clip.camera.elevationDeg }
  const viewAngles = view ?? presetAngles(cameraPreset, hero)
  const c = boundsCenter(bounds)
  const fc = boundsCenter(figureBounds)
  const span = Math.max(bounds.max[0] - bounds.min[0], bounds.max[2] - bounds.min[2])
  const floorRadius = Math.max(1.3, span * 0.75 + 0.3)

  return (
    <Canvas
      className={className}
      style={{ touchAction: 'none', ...style }}
      frameloop="demand"
      dpr={[1, 2]}
      camera={{ fov: 30, near: 0.05, far: 60, position: [3, 1.6, 4] }}
      gl={{ antialias: true, alpha: true, preserveDrawingBuffer: !!preserveDrawingBuffer, powerPreference: 'high-performance' }}
      onCreated={({ gl }) => {
        gl.toneMapping = THREE.NeutralToneMapping
        gl.toneMappingExposure = 1.0
      }}
    >
      {background !== 'transparent' && <color attach="background" args={[background]} />}
      <Stage center={[c[0], 0, c[2]]} radius={floorRadius} target={clip.camera.target ?? fc} background={background} />
      <ClipScene
        clip={clip}
        playing={playing && t === undefined}
        speed={sp}
        t={t}
        highlight={highlight}
        bodyColor={bodyColor}
        accent={accent}
        onPhase={onPhase}
        onEvaluate={onEvaluate}
      />
      <CameraRig
        bounds={bounds}
        view={viewAngles}
        target={cameraTarget ?? clip.camera.target}
        distance={cameraDistance ?? clip.camera.distance}
        distanceScale={1 / (clip.camera.zoom ?? 1)}
        instant={instantCamera}
        interactive={interactive}
        frameKey={clip.id}
      />
      <ReadySignal onReady={onReady} />
      {children}
    </Canvas>
  )
}

export default DemoCanvas
