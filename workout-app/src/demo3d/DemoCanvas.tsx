/**
 * <DemoCanvas> — the embeddable 3D exercise viewer.
 *
 *   const DemoCanvas = lazy(() => import('@/demo3d/DemoCanvas'))
 *   <DemoCanvas clipId="barbell-bench-press" playing speed={1} cameraPreset="three-quarter" />
 *
 * Renders on demand: frames are drawn only while playing, while the camera is
 * animating / being dragged / damping, while highlight fades run, and for a
 * few settle frames after mount (environment lighting) — never while the
 * document is hidden, and nothing at all while `active` is false.
 */
import { type CSSProperties, type ReactNode, useCallback, useMemo, useRef, useState, useSyncExternalStore } from 'react'
import * as THREE from 'three'
import { Canvas } from '@react-three/fiber'
import type { ClipPhase } from './clips/types'
import { getClip } from './clips/registry'
import { clipBounds } from './clips/evaluate'
import type { EvaluatedFrame } from './clips/evaluate'
import type { Bounds } from './props/types'
import { type DisplayRegion, displayRegions, fallbackDisplay } from '@/data/anatomy/display'
import type { RegionalWorkMap } from '@/data/anatomy/workMap'
import type { AnatomyDebug, AnatomyMode, MuscleHighlight } from './rig/mannequin-view'
import { DEFAULT_ACCENT, DEFAULT_BODY_COLOR } from './rig/mannequin-view'
import { anatomyReveal, onAnatomyBake } from './rig/anatomyBake'
import type { AnatomyHit } from './anatomy/hit'
import { ClipScene } from './scene/ClipScene'
import { CameraRig, type ViewChange } from './scene/CameraRig'
import { ContextRestore } from './scene/ContextRestore'
import { Settle } from './scene/Settle'
import { Stage, type RenderQuality } from './scene/Stage'
import { useResolvedColor } from './scene/color'
import { fallbackBounds } from './scene/fallback'
import { boundsCenter, presetAngles, type CameraPreset, type ViewAngles } from './scene/fit'

export type { CameraPreset, ViewAngles } from './scene/fit'
export type { ViewChange } from './scene/CameraRig'
export type { AnatomyDebug, AnatomyMode, MuscleHighlight } from './rig/mannequin-view'
export type { AnatomyHit } from './anatomy/hit'
export type { RenderQuality } from './scene/Stage'

/* three ≥ r183 warns that THREE.Clock is deprecated; react-three-fiber 9 still
   creates one internally. Drop exactly that message, forward everything else. */
let consoleFilterInstalled = false
function installThreeConsoleFilter() {
  if (consoleFilterInstalled) return
  consoleFilterInstalled = true
  const prev = THREE.getConsoleFunction() as ((type: 'log' | 'warn' | 'error', message: string, ...params: unknown[]) => void) | null
  THREE.setConsoleFunction((type, message, ...params) => {
    if (type === 'warn' && typeof message === 'string' && message.startsWith('THREE.Clock:')) return
    if (prev) prev(type, message, ...params)
    else if (type === 'error') console.error(message, ...params)
    else if (type === 'warn') console.warn(message, ...params)
    else console.log(message, ...params)
  })
}
installThreeConsoleFilter()

/** 'low' on phones / low-memory or low-core devices, else 'high'. */
export function detectQuality(): RenderQuality {
  if (typeof window === 'undefined' || typeof navigator === 'undefined') return 'high'
  const coarse = typeof matchMedia !== 'undefined' && matchMedia('(pointer: coarse)').matches
  const small = typeof screen !== 'undefined' && Math.min(screen.width, screen.height) < 820
  const cores = navigator.hardwareConcurrency ?? 8
  const mem = (navigator as Navigator & { deviceMemory?: number }).deviceMemory ?? 8
  return (coarse && small) || cores <= 4 || mem <= 4 ? 'low' : 'high'
}

export interface DemoCanvasProps {
  clipId: string
  playing?: boolean
  /** Playback speed multiplier, clamped to 0.25–1.5. */
  speed?: number
  /** Freeze at normalised time 0..1 (scrubbing). Overrides playback. */
  t?: number
  cameraPreset?: CameraPreset
  highlight?: MuscleHighlight
  /** Primary-muscle colour. Any CSS colour, including oklch() and `var(--token)`. */
  accent?: string
  /** Secondary-muscle colour (default: a soft mix of body and accent). Same formats as `accent`. */
  secondaryAccent?: string
  /** Mannequin clay colour. Same formats as `accent`. */
  bodyColor?: string
  /** 'transparent' (default) or a CSS colour. */
  background?: 'transparent' | string
  onPhase?: (phase: ClipPhase, index: number) => void
  className?: string
  style?: CSSProperties
  /**
   * false = the viewer is off-screen / hidden: no frames at all (render loop
   * set to 'never', orbit controls and their damping disabled). Default true.
   */
  active?: boolean
  /** Change to re-frame the camera to `cameraPreset` (also when the preset is unchanged). */
  resetKey?: string | number
  /** The user started dragging / pinching the view. */
  onOrbitStart?: () => void
  /** The user released the view. */
  onOrbitEnd?: () => void
  /** Camera moved (≤ once per frame); `user` distinguishes drags from preset animations. */
  onViewChange?: (view: ViewChange) => void
  /** The clip threw / produced an invalid pose; the viewer shows the idle stance instead. */
  onClipError?: (error: unknown, clipId: string) => void
  /** Rendering tier. 'auto' (default) picks 'low' on phones and low-end devices. */
  quality?: 'auto' | RenderQuality
  /** Device-pixel-ratio cap (default 2 on 'high', 1.6 on 'low'). */
  maxDpr?: number
  /**
   * Frames-per-second cap while the clip plays (ambient backdrops that stay on screen for long).
   * Default: no cap (every display frame).
   */
  maxFps?: number
  /** Advanced: explicit view angles (overrides cameraPreset). */
  view?: ViewAngles
  /**
   * Frame this box instead of the clip's (the worked muscles in Muscles / Work map mode,
   * `anatomy/focus.ts`); the view angles still come from `cameraPreset` / `view`.
   */
  focus?: Bounds | null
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
  /** Called once the scene is fully lit and settled (first stable frames). */
  onReady?: () => void
  /** Advanced: extra R3F children rendered inside the canvas (dev tools). */
  children?: ReactNode
  /** Clay (default, the v2 look), Muscles or Work map (V3-SPEC §8.1). */
  anatomy?: AnatomyMode
  /**
   * The cited work map painted in Work map mode: the one that matches the clip (`clipWorkMap`), or
   * null / unset for the v2 highlight on the atlas (V3-SPEC §8.2 rules 3 and 5).
   */
  workMap?: RegionalWorkMap | null
  /** Reveal the reasoning-only splits, hatched (settings; §17 decision 26). Default false. */
  showReasoningSplits?: boolean
  /** Dev overlay: u/v, regions, fibre lines or slots. */
  anatomyDebug?: AnatomyDebug
  /** A tap (not a drag) on the figure; null when it landed on empty space. */
  onFigureTap?: (hit: AnatomyHit | null) => void
}

/** The anatomy bake has landed and its reveal is over. */
const anatomyBaked = () => anatomyReveal() >= 1

const NO_REGIONS: readonly DisplayRegion[] = []

export function DemoCanvas({
  clipId,
  playing = true,
  speed = 1,
  t,
  cameraPreset = 'three-quarter',
  highlight,
  accent = DEFAULT_ACCENT,
  secondaryAccent,
  bodyColor = DEFAULT_BODY_COLOR,
  background = 'transparent',
  onPhase,
  className,
  style,
  active = true,
  resetKey,
  onOrbitStart,
  onOrbitEnd,
  onViewChange,
  onClipError,
  quality = 'auto',
  maxDpr,
  maxFps,
  view,
  focus,
  cameraTarget,
  cameraDistance,
  instantCamera,
  interactive = true,
  preserveDrawingBuffer,
  onEvaluate,
  onReady,
  children,
  anatomy,
  workMap,
  showReasoningSplits = false,
  anatomyDebug,
  onFigureTap,
}: DemoCanvasProps) {
  const clip = getClip(clipId)
  const hp = (highlight ?? clip?.muscles)?.primary
  const hs = (highlight ?? clip?.muscles)?.secondary
  const hKey = `${hp?.join(',')}|${hs?.join(',')}`
  // what the work map paints: only computed in that mode (and for the regions debug view)
  const workRegions = useMemo((): readonly DisplayRegion[] => {
    if (anatomy !== 'work' && anatomyDebug !== 'regions') return NO_REGIONS
    if (workMap) return displayRegions(workMap, { showReasoningSplits })
    return fallbackDisplay(hp ?? [], hs ?? [])
    // the highlight arrives as a fresh object each render: its contents are the key
  }, [anatomy, anatomyDebug, workMap, showReasoningSplits, hKey])
  // bounds evaluate the clip: a throwing clip must not take the viewer down
  const framing = useMemo((): { bounds: Bounds; figure: Bounds; error?: unknown } | null => {
    if (!clip) return null
    try {
      return { bounds: clipBounds(clip, 12, clip.camera.fit !== 'figure'), figure: clipBounds(clip, 8, false) }
    } catch (error) {
      const b = fallbackBounds()
      return { bounds: b, figure: b, error }
    }
  }, [clip])
  const sp = Math.min(1.5, Math.max(0.25, speed))
  const tier: RenderQuality = useMemo(() => (quality === 'auto' ? detectQuality() : quality), [quality])
  const dprCap = maxDpr ?? (tier === 'low' ? 1.6 : 2)
  const accentC = useResolvedColor(accent) ?? DEFAULT_ACCENT
  const bodyC = useResolvedColor(bodyColor) ?? DEFAULT_BODY_COLOR
  const secondaryC = useResolvedColor(secondaryAccent)
  const bgC = useResolvedColor(background === 'transparent' ? undefined : background)

  // a clip failure hides the equipment → refresh the (otherwise cached) contact shadow
  const [faults, setFaults] = useState(0)
  const errRef = useRef(onClipError)
  errRef.current = onClipError
  const handleClipError = useCallback((error: unknown, id: string) => {
    setFaults((n) => n + 1)
    if (errRef.current) errRef.current(error, id)
    else console.error(`[demo3d] clip "${id}" failed; showing the idle stance instead`, error)
  }, [])

  // a restored WebGL context brings back empty render targets → rebuild the staging
  // (environment capture + contact shadow) and re-run the settle frames
  const [glGeneration, setGlGeneration] = useState(0)
  const onContextRestored = useCallback(() => setGlGeneration((n) => n + 1), [])
  // …and one that never comes back fails the viewer, so its error boundary offers a retry
  // (a fresh canvas and context) instead of a blank frame.
  const [glLost, setGlLost] = useState(false)
  const onContextGaveUp = useCallback(() => setGlLost(true), [])
  const baked = useSyncExternalStore(onAnatomyBake, anatomyBaked, anatomyBaked)
  if (glLost) throw new Error('[demo3d] the WebGL context was lost and not restored')

  if (!clip || !framing) {
    return <div className={className} style={style} data-demo-missing={clipId} />
  }
  const { bounds, figure } = framing
  const viewAngles = view ?? presetAngles(cameraPreset, clip.camera)
  const c = boundsCenter(bounds)
  const fc = boundsCenter(figure)
  const span = Math.max(bounds.max[0] - bounds.min[0], bounds.max[2] - bounds.min[2])
  const floorRadius = Math.max(1.3, span * 0.75 + 0.3)
  const animating = active && playing && t === undefined

  return (
    <Canvas
      className={className}
      style={{ touchAction: 'none', ...style }}
      // the anatomy bake lands from a worker after the first frame (tests and tools wait for "baked")
      data-anatomy={baked ? 'baked' : 'clay'}
      frameloop={active ? 'demand' : 'never'}
      dpr={[1, Math.max(1, dprCap)]}
      camera={{ fov: 30, near: 0.05, far: 60, position: [3, 1.6, 4] }}
      gl={{ antialias: true, alpha: true, preserveDrawingBuffer: !!preserveDrawingBuffer, powerPreference: 'high-performance' }}
      onCreated={({ gl }) => {
        gl.toneMapping = THREE.NeutralToneMapping
        gl.toneMappingExposure = 1.0
      }}
    >
      {bgC && <color attach="background" args={[bgC]} />}
      <ContextRestore onRestored={onContextRestored} onGaveUp={onContextGaveUp} />
      <Stage
        key={glGeneration}
        center={[c[0], 0, c[2]]}
        radius={floorRadius}
        target={clip.camera.target ?? fc}
        background={bgC ?? 'transparent'}
        quality={tier}
        animating={animating}
        shadowKey={`${clip.id}|${t ?? ''}|${faults}`}
      />
      <ClipScene
        clip={clip}
        playing={playing && t === undefined}
        speed={sp}
        t={t}
        highlight={highlight}
        bodyColor={bodyC}
        accent={accentC}
        secondaryAccent={secondaryC}
        onPhase={onPhase}
        onEvaluate={onEvaluate}
        onClipError={handleClipError}
        preflightError={framing.error}
        active={active}
        maxFps={maxFps}
        anatomy={anatomy}
        workRegions={workRegions}
        anatomyDebug={anatomyDebug}
        onFigureTap={onFigureTap}
      />
      <CameraRig
        bounds={focus ?? bounds}
        view={viewAngles}
        target={cameraTarget ?? (focus ? undefined : clip.camera.target)}
        distance={cameraDistance ?? (focus ? undefined : clip.camera.distance)}
        distanceScale={focus ? 1 : 1 / (clip.camera.zoom ?? 1)}
        instant={instantCamera}
        interactive={interactive}
        frameKey={clip.id}
        resetKey={resetKey}
        active={active}
        onOrbitStart={onOrbitStart}
        onOrbitEnd={onOrbitEnd}
        onViewChange={onViewChange}
      />
      <Settle active={active} settleKey={`${clip.id}|${glGeneration}`} onSettled={onReady} />
      {children}
    </Canvas>
  )
}

export default DemoCanvas
