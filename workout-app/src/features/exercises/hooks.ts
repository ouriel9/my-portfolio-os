/**
 * Live hooks for the exercises module. Each one is scoped to what is on screen.
 */
import { useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import type { ExerciseDef } from '@/core/types'
import { getBuiltinExercise, healCustomExercise } from '@/data/library'
import { getLastBests, getRecentExerciseIds, type BestSet } from './data'

/** Built-ins resolve synchronously; custom ids are read live (undefined while loading, null when missing). */
export function useExerciseById(id: string): ExerciseDef | null | undefined {
  const builtin = getBuiltinExercise(id)
  const custom = useLiveQuery(async () => {
    if (builtin) return null
    const ex = await db.customExercises.get(id)
    return ex ? healCustomExercise(ex) : null
  }, [id, !!builtin])
  return builtin ?? custom
}

/** Best set last time for the given exercises (one bounded query per id, one live subscription). */
export function useLastBests(exercises: ExerciseDef[]): Record<string, BestSet> | undefined {
  const key = exercises.map((e) => e.id).join('|')
  const list = useMemo(() => exercises.map((e) => ({ id: e.id, logType: e.logType })), [key]) // eslint-disable-line react-hooks/exhaustive-deps
  return useLiveQuery(() => getLastBests(list), [list])
}

/** Recently trained exercise ids (newest first). Only queries while `enabled`. */
export function useRecentExerciseIds(enabled: boolean, limit = 8): string[] {
  return useLiveQuery(async () => (enabled ? getRecentExerciseIds(limit) : []), [enabled, limit], []) ?? []
}

/* ───────────────────────── theme colours for the 3D engine ───────────────────────── */

let probe: CanvasRenderingContext2D | null | undefined

/** Resolve any CSS colour (oklch, color-mix…) to `rgb(r g b)` that three.js can parse. */
export function cssColorToRgb(css: string): string | null {
  if (!css) return null
  if (probe === undefined) {
    try {
      const c = document.createElement('canvas')
      c.width = c.height = 1
      probe = c.getContext('2d', { willReadFrequently: true })
    } catch {
      probe = null
    }
  }
  if (!probe) return null
  probe.clearRect(0, 0, 1, 1)
  probe.fillStyle = '#000'
  probe.fillStyle = css
  probe.fillRect(0, 0, 1, 1)
  const [r, g, b, a] = probe.getImageData(0, 0, 1, 1).data
  if (a === 0) return null
  return `rgb(${r}, ${g}, ${b})`
}

export interface MuscleColors {
  /** CSS colours for DOM swatches. */
  primaryCss: string
  secondaryCss: string
  /** sRGB strings for the WebGL engine (three.js cannot parse oklch). */
  primary: string | undefined
  secondary: string | undefined
}

function readMuscleColors(): MuscleColors {
  const cs = getComputedStyle(document.documentElement)
  const p = cs.getPropertyValue('--color-muscle').trim()
  const s = cs.getPropertyValue('--color-muscle-soft').trim()
  return {
    primaryCss: 'var(--color-muscle)',
    secondaryCss: 'var(--color-muscle-soft)',
    primary: cssColorToRgb(p) ?? undefined,
    secondary: cssColorToRgb(s) ?? undefined,
  }
}

/** The theme's muscle highlight colours, re-read whenever the theme attribute changes. */
export function useMuscleColors(): MuscleColors {
  const [colors, setColors] = useState(readMuscleColors)
  useEffect(() => {
    const root = document.documentElement
    const mo = new MutationObserver(() =>
      setColors((prev) => {
        const next = readMuscleColors()
        return next.primary === prev.primary && next.secondary === prev.secondary ? prev : next
      }),
    )
    mo.observe(root, { attributes: true, attributeFilter: ['data-theme'] })
    return () => mo.disconnect()
  }, [])
  return colors
}

/** Page visibility as state (the 3D loop pauses while hidden). */
export function useDocumentVisible(): boolean {
  const [visible, setVisible] = useState(() => typeof document === 'undefined' || document.visibilityState !== 'hidden')
  useEffect(() => {
    const on = () => setVisible(document.visibilityState !== 'hidden')
    document.addEventListener('visibilitychange', on)
    return () => document.removeEventListener('visibilitychange', on)
  }, [])
  return visible
}

/** True while the element is (near) the viewport. */
export function useInView(el: Element | null, rootMargin = '0px'): boolean {
  const [inView, setInView] = useState(false)
  useEffect(() => {
    if (!el || typeof IntersectionObserver === 'undefined') {
      setInView(true)
      return
    }
    const io = new IntersectionObserver((entries) => setInView(entries.some((e) => e.isIntersecting)), { rootMargin })
    io.observe(el)
    return () => io.disconnect()
  }, [el, rootMargin])
  return inView
}
