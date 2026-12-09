/**
 * The current exercise's 3D demo, large in the upper part of the screen, behind a solid scrim
 * (no blur) so the text above it stays readable. Decoration only: aria-hidden, never takes a
 * touch, and silently absent when the exercise has no clip, the engine chunk fails or WebGL is
 * unavailable. Plays slowly while preparing / working; paused in rest; a still frame (the rep's
 * start position) with reduced motion. Capped at 30 fps: it stays on screen for the whole workout
 * with the screen kept on, and a slow, dimmed figure needs no more (no frames at all while the
 * app is hidden, none while paused).
 */
import { Suspense, lazy } from 'react'
import { hasClip } from '@/demo3d/clip-ids'
import { useReducedMotion } from '@/ui/motion'
import { QuietBoundary } from './ErrorBoundary'

const DemoCanvas = lazy(() => import('@/demo3d/DemoCanvas'))

export function FocusBackdrop({ clipId, playing }: { clipId: string | null | undefined; playing: boolean }) {
  const reduced = useReducedMotion()
  if (!hasClip(clipId)) return null
  return (
    <div aria-hidden className="pointer-events-none absolute inset-x-0 top-0 h-[64%] select-none" data-focus-backdrop={clipId}>
      <QuietBoundary resetKey={clipId}>
        <Suspense fallback={null}>
          <DemoCanvas
            key={clipId}
            clipId={clipId}
            playing={playing && !reduced}
            t={reduced ? 0 : undefined}
            speed={0.6}
            maxFps={30}
            cameraPreset="three-quarter"
            background="transparent"
            interactive={false}
            className="size-full"
            style={{ touchAction: 'auto', pointerEvents: 'none' }}
          />
        </Suspense>
      </QuietBoundary>
      {/* Solid scrim: the figure reads as a calm silhouette, the text stays AA. */}
      <div className="absolute inset-0 bg-bg/78" />
    </div>
  )
}
