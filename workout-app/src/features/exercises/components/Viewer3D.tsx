/**
 * Lazy chunk: the only module of this feature that imports the 3D engine
 * (three.js + react-three-fiber + the clip registry). Loaded with React.lazy
 * from TechniqueViewer so the library and the text stay small and fast.
 *
 * Clip resolution:
 *  1. the exercise's own clip (`exercise.animation`, = exercise id for built-ins);
 *  2. otherwise a neutral stance: an `idle*` clip frozen at t = 0, else the first
 *     registered clip frozen at t = 0, always with the exercise's muscles lit;
 *  3. otherwise nothing ('none').
 */
import { useEffect, useMemo, useState } from 'react'
import { DemoCanvas, type AnatomyHit, type AnatomyMode, type CameraPreset } from '@/demo3d/DemoCanvas'
import { getClip, listClipIds } from '@/demo3d/clips/registry'
import { framingFor, workedDefs } from '@/demo3d/anatomy/focus'
import { presetAngles } from '@/demo3d/scene/fit'
import type { MuscleId } from '@/core/types'
import type { RegionalWorkMap } from '@/data/anatomy/workMap'

export type ViewerStatus = 'clip' | 'fallback' | 'none'

export interface Viewer3DProps {
  clipId: string | null
  primary: MuscleId[]
  secondary: MuscleId[]
  playing: boolean
  speed: number
  preset: CameraPreset
  /** Bump to re-frame the same preset after the user orbited away. */
  reframe?: number
  /** False when off-screen / document hidden: the engine renders nothing (no damping tail). */
  active?: boolean
  accent?: string
  secondaryAccent?: string
  className?: string
  onStatus: (status: ViewerStatus) => void
  onReady: () => void
  /** Clay (default), Muscles or Work map (V3-SPEC §8.1). */
  anatomy?: AnatomyMode
  /** The map that matches the clip, or null (the v2 highlight on the atlas). */
  workMap?: RegionalWorkMap | null
  showReasoningSplits?: boolean
  /** A tap on the figure (Muscles and Work map only). */
  onFigureTap?: (hit: AnatomyHit | null) => void
}

export function resolveClip(clipId: string | null): { id: string | null; status: ViewerStatus } {
  if (clipId && getClip(clipId)) return { id: clipId, status: 'clip' }
  const ids = listClipIds()
  const fallback = ids.find((id) => id.startsWith('idle')) ?? ids[0] ?? null
  return { id: fallback, status: fallback ? 'fallback' : 'none' }
}

export default function Viewer3D({
  clipId,
  primary,
  secondary,
  playing,
  speed,
  preset,
  reframe = 0,
  active = true,
  accent,
  secondaryAccent,
  className,
  onStatus,
  onReady,
  anatomy = 'clay',
  workMap,
  showReasoningSplits,
  onFigureTap,
}: Viewer3DProps) {
  const { id, status } = resolveClip(clipId)
  // A clip that throws at runtime falls back to the engine's idle stance; reflect it in the UI.
  const [clipFailed, setClipFailed] = useState(false)
  useEffect(() => setClipFailed(false), [id])

  useEffect(() => {
    onStatus(clipFailed && status === 'clip' ? 'fallback' : status)
  }, [status, clipFailed, onStatus])

  // Muscles and Work map frame the worked muscles (a fibre or a level must read on a 360 px phone);
  // clay keeps the clip's own framing. A clip that throws keeps its framing too.
  const mapForClip = status === 'clip' && !clipFailed ? workMap : null
  // the muscle lists arrive as fresh arrays each render: their contents are the key
  const primaryKey = primary.join(',')
  const worked = useMemo(() => workedDefs(mapForClip, primaryKey ? (primaryKey.split(',') as MuscleId[]) : []), [mapForClip, primaryKey])
  const focus = useMemo(() => {
    if (anatomy === 'clay' || !id) return null
    const clip = getClip(id)
    try {
      return clip ? framingFor(clip, worked, presetAngles(preset, clip.camera)) : null
    } catch {
      return null
    }
  }, [anatomy, id, worked, preset])

  if (!id) return null
  return (
    <DemoCanvas
      clipId={id}
      playing={status === 'clip' && playing}
      speed={speed}
      t={status === 'fallback' ? 0 : undefined}
      cameraPreset={preset}
      focus={focus}
      resetKey={reframe}
      active={active}
      highlight={{ primary, secondary }}
      accent={accent}
      secondaryAccent={secondaryAccent}
      onClipError={() => setClipFailed(true)}
      className={className}
      onReady={onReady}
      anatomy={anatomy}
      // the fallback stance is not the exercise's clip: its map would not match (§8.2 rule 3)
      workMap={mapForClip}
      showReasoningSplits={showReasoningSplits}
      onFigureTap={anatomy === 'clay' ? undefined : onFigureTap}
    />
  )
}
