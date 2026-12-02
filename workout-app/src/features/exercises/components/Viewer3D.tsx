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
import { useEffect } from 'react'
import { DemoCanvas, type CameraPreset } from '@/demo3d/DemoCanvas'
import { getClip, listClipIds } from '@/demo3d/clips/registry'
import type { MuscleId } from '@/core/types'

export type ViewerStatus = 'clip' | 'fallback' | 'none'

export interface Viewer3DProps {
  clipId: string | null
  primary: MuscleId[]
  secondary: MuscleId[]
  playing: boolean
  speed: number
  preset: CameraPreset
  accent?: string
  className?: string
  onStatus: (status: ViewerStatus) => void
  onReady: () => void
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
  accent,
  className,
  onStatus,
  onReady,
}: Viewer3DProps) {
  const { id, status } = resolveClip(clipId)

  useEffect(() => {
    onStatus(status)
  }, [status, onStatus])

  if (!id) return null
  return (
    <DemoCanvas
      clipId={id}
      playing={status === 'clip' && playing}
      speed={speed}
      t={status === 'fallback' ? 0 : undefined}
      cameraPreset={preset}
      highlight={{ primary, secondary }}
      accent={accent}
      className={className}
      onReady={onReady}
    />
  )
}
