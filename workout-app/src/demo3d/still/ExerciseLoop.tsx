/**
 * The exercise loop (V3-WORKOUT-UX §3.13): a small animated picture of what an exercise is, for
 * someone who does not know the workout. One rep of the clip's pre-rendered strip (exerciseLoops),
 * stepped frame by frame with a CSS `steps()` animation, about one rep per 2.4 s. No WebGL and no
 * three.js: the strip is a plain image, fetched lazily, only for the exercise on screen.
 *
 *   <ExerciseLoop clipId={exercise.animation} name={L.text(exercise.name)} size={48} />
 *
 *  - clipId: the exercise's clip id; an exercise without a loop (no clip, a stretch, unknown)
 *    renders nothing, so a host can place it unconditionally and never gets an empty box.
 *  - size: CSS px of the square (the strip's cells are sharp up to LOOP_MAX_CSS = 96 at dpr 2).
 *  - Reduced motion: no animation, the middle frame of the rep (the far end of the movement).
 *  - The picture is one image for assistive tech, labelled "<name> · הדגמה". The box is
 *    direction-agnostic (the strip is slid in physical pixels, so RTL does not mirror it).
 */
import { useEffect, useState } from 'react'
import { defineStrings, useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { useReducedMotion } from '@/ui/motion'
import { LOOP_REP_MS, exerciseLoop, loadLoopUrl, peekLoopUrl, stillFrame, type ExerciseLoopEntry } from './exerciseLoops'

export const exerciseLoopStrings = defineStrings({
  en: {
    /** Accessible name: "Bench press · demo". */
    label: (name: string) => `${name} · demo`,
    fallback: 'Exercise demo',
  },
  he: {
    label: (name: string) => `${name} · הדגמה`,
    fallback: 'הדגמת התרגיל',
  },
  fr: {
    label: (name: string) => `${name} · démo`,
    fallback: 'Démo de l’exercice',
  },
})

/** The strip's URL, loaded once the loop is mounted (null until then, and when the file is missing). */
function useLoopUrl(loop: ExerciseLoopEntry | null): string | null {
  const [state, setState] = useState<{ id: string; url: string } | null>(() => {
    const url = loop ? peekLoopUrl(loop) : undefined
    return loop && url ? { id: loop.id, url } : null
  })
  const id = loop?.id
  useEffect(() => {
    if (!loop) return
    let live = true
    void loadLoopUrl(loop).then((url) => {
      if (live && url) setState({ id: loop.id, url })
    })
    return () => {
      live = false
    }
    // the entry is a fixed manifest row: its id names it
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id])
  return loop && state?.id === loop.id ? state.url : null
}

export interface ExerciseLoopProps {
  /** The exercise's clip id (`ExerciseDef.animation`); null / unknown / a stretch: nothing is shown. */
  clipId: string | null | undefined
  /** The exercise's name, for the accessible label. */
  name?: string
  /** CSS px of the square. Default 48. */
  size?: number
  className?: string
}

export function ExerciseLoop({ clipId, name, size = 48, className }: ExerciseLoopProps) {
  const t = useStrings(exerciseLoopStrings)
  const reduced = useReducedMotion()
  const loop = exerciseLoop(clipId)
  const url = useLoopUrl(loop)
  if (!loop) return null

  const n = loop.frames
  const still = !!reduced
  return (
    <div
      role="img"
      aria-label={name?.trim() ? t.label(name.trim()) : t.fallback}
      data-exercise-loop={loop.id}
      data-motion={still ? 'still' : 'play'}
      dir="ltr"
      style={{ width: size, height: size }}
      className={cn('relative shrink-0 overflow-hidden rounded-xl bg-tonal', className)}
    >
      {url && (
        <img
          src={url}
          alt=""
          width={n * size}
          height={size}
          decoding="async"
          draggable={false}
          data-loop-strip=""
          data-frames={n}
          className="pointer-events-none absolute top-0 left-0 max-w-none select-none"
          style={{
            width: `${n * 100}%`,
            height: '100%',
            ...(still
              ? { transform: `translateX(${(-stillFrame(n) * 100) / n}%)` }
              : { animation: `exercise-loop ${LOOP_REP_MS}ms steps(${n}, end) infinite`, willChange: 'transform' }),
          }}
        />
      )}
    </div>
  )
}
