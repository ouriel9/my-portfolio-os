/**
 * A still frame of an exercise's 3D clip, for cue diagrams (docs/V2-CONTRACTS.md §3–4).
 *
 *   <PoseStill exerciseId="cable-reverse-fly" phase={0.33} view="front"
 *              highlight={['lGrip', 'rear-delts']} overlays={[{ type: 'level', at: 'shoulder' }]} size={280} />
 *
 *  - phase: normalised clip time t ∈ [0, 1] (`clip.frame(t)`), one loop = one rep.
 *  - view: the 3D viewer's camera presets ('three-quarter' = the clip's hero camera).
 *  - highlight: joint / landmark names (rig/landmarks POSE_TARGETS → a ring marker, dashed when
 *    the body hides the point) or muscle ids (MUSCLES → that muscle tinted with the accent).
 *  - overlays: angle arcs at ANGLE_JOINTS with "165°", level lines (pulley / shoulder / hip),
 *    motion arrows in the lifter's frame (still/overlay). SVG on top of the image, in theme
 *    tokens, so a theme switch restyles them without a new render.
 *  - size: CSS px of the square box (default 240; never wider than its container).
 *
 * The picture comes from ONE shared offscreen renderer (still/engine, loaded with `import()` so
 * three.js stays out of the page chunk): rendered once the box is near the viewport, queued,
 * cached as an image (still/cache) and shown as <img>. Until then a static tonal box holds the
 * space; an exercise without a clip, or a failed render, shows a labelled fallback (with a retry
 * for failures). The whole still is one image for assistive tech: named by `label` (else
 * "<exercise> — demo still") and described by what the overlay shows (angles with their values,
 * level lines, arrows, marked points; still/describe). Nothing moves, so reduced motion needs
 * nothing special.
 */
import { useEffect, useId, useRef, useState } from 'react'
import type { PoseOverlay, PoseView } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { useL, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { hasClip } from '../clip-ids'
import { resolveColor } from '../scene/color'
import { STILL_ACCENT, STILL_BODY, splitHighlight } from './cache'
import { describeStill } from './describe'
import type { StillHandle } from './engine'
import type { StillShape } from './overlay'
import { StillOverlay } from './StillOverlay'
import { stillStrings } from './strings'

export interface PoseStillProps {
  exerciseId: string
  phase: number
  view: PoseView
  highlight?: string[]
  overlays?: PoseOverlay[]
  /** Square box size in CSS px. Default 240. */
  size?: number
  /** Accessible description (e.g. the cue text). */
  label?: string
  className?: string
  /** The figure's look (V3-SPEC §8.1): clay (default), muscles (fibre direction) or the work map. */
  anatomy?: 'clay' | 'muscles' | 'work'
}

/** The theme's muscle accent as #rrggbb, re-read when the theme attribute changes. */
function useAccent(): string {
  const read = () => resolveColor('var(--color-muscle)') ?? STILL_ACCENT
  const [accent, setAccent] = useState(read)
  useEffect(() => {
    if (typeof MutationObserver === 'undefined') return
    const mo = new MutationObserver(() => setAccent(read()))
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class', 'style'] })
    return () => mo.disconnect()
  }, [])
  return accent
}

/** True once the element has come within 300 px of the viewport (stays true). */
function useNearViewport(el: Element | null): boolean {
  const [near, setNear] = useState(false)
  useEffect(() => {
    if (!el || near) return
    if (typeof IntersectionObserver === 'undefined') {
      setNear(true)
      return
    }
    const io = new IntersectionObserver(
      (entries) => {
        if (entries.some((e) => e.isIntersecting)) {
          setNear(true)
          io.disconnect()
        }
      },
      { rootMargin: '300px' },
    )
    io.observe(el)
    return () => io.disconnect()
  }, [el, near])
  return near
}

interface Shown {
  url: string
  shapes: StillShape[]
}

export function PoseStill({ exerciseId, phase, view, highlight, overlays, size = 240, label, className, anatomy }: PoseStillProps) {
  const t = useStrings(stillStrings)
  const L = useL()
  const [el, setEl] = useState<HTMLDivElement | null>(null)
  const near = useNearViewport(el)
  const accent = useAccent()
  const dpr = typeof window !== 'undefined' ? window.devicePixelRatio || 1 : 1
  const clip = hasClip(exerciseId)
  const [shown, setShown] = useState<Shown | null>(null)
  const [failed, setFailed] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const held = useRef<StillHandle | null>(null)
  const descId = useId()

  const name = label?.trim() || `${L.text(getBuiltinExercise(exerciseId)?.name) || exerciseId} — ${t.still}`
  const spec = JSON.stringify([exerciseId, phase, view, highlight ?? [], overlays ?? [], size, dpr, accent, anatomy])

  // the image on screen stays held until the next one is ready, or the still unmounts
  useEffect(
    () => () => {
      held.current?.release()
      held.current = null
    },
    [],
  )

  useEffect(() => {
    if (!clip || !near) return
    let cancelled = false
    let handle: StillHandle | null = null
    setFailed(false)
    import('./engine')
      .then((engine) => {
        if (cancelled) return
        const shapes = engine.stillShapes({ clipId: exerciseId, phase, view, highlight, overlays })
        const { muscles } = splitHighlight(highlight)
        handle = engine.acquireStill({ clipId: exerciseId, phase, view, muscles, body: STILL_BODY, accent, size, dpr, mode: anatomy })
        return handle.promise.then((img) => {
          if (cancelled) return
          const prev = held.current
          held.current = handle
          handle = null
          setShown({ url: img.url, shapes })
          if (prev && prev !== held.current) prev.release()
        })
      })
      .catch((err: unknown) => {
        if (cancelled) return
        handle?.release()
        handle = null
        held.current?.release()
        held.current = null
        setShown(null)
        setFailed(true)
        console.warn(`[PoseStill] ${exerciseId} @ ${phase} (${view}) could not render`, err)
      })
    return () => {
      cancelled = true
      handle?.release()
    }
    // `spec` carries every input of the request
  }, [spec, clip, near, attempt])

  const box = { width: size, maxWidth: '100%', aspectRatio: '1 / 1' } as const

  if (!clip || failed) {
    const msg = clip ? t.failed : t.noClip
    return (
      <div
        ref={setEl}
        data-pose-still={exerciseId}
        data-state={clip ? 'error' : 'no-clip'}
        className={cn('flex flex-col items-center justify-center gap-1 rounded-lg bg-tonal p-3 text-center', className)}
        style={box}
      >
        <div role="img" aria-label={`${name}. ${msg}`} className="text-caption text-ink-2">
          {msg}
        </div>
        {clip && (
          <Button variant="ghost" onClick={() => setAttempt((a) => a + 1)}>
            {t.retry}
          </Button>
        )}
      </div>
    )
  }

  const description = shown ? describeStill(shown.shapes, t.describe) : ''

  return (
    <div
      ref={setEl}
      role="img"
      aria-label={name}
      aria-describedby={description ? descId : undefined}
      aria-busy={shown ? undefined : true}
      data-pose-still={exerciseId}
      data-state={shown ? 'ready' : 'loading'}
      className={cn('relative overflow-hidden rounded-lg bg-tonal', className)}
      style={box}
    >
      {shown && (
        <>
          <img src={shown.url} alt="" draggable={false} className="absolute inset-0 size-full select-none" />
          <StillOverlay shapes={shown.shapes} size={size} locale={L.locale} levelLabel={(at) => t.level[at]} />
          {description && (
            <span id={descId} hidden>
              {description}
            </span>
          )}
        </>
      )}
    </div>
  )
}

export default PoseStill
