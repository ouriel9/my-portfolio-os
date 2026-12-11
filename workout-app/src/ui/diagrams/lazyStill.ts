/**
 * The pose-still renderer (three.js) as a lazily loaded component. A lazy component keeps a
 * rejected import for good, so after a failed load (offline before the chunk was cached, or a
 * deploy replaced it) the getter hands out a fresh one that imports again: read it on each attempt.
 */
import { lazy, type LazyExoticComponent } from 'react'
import type { PoseStill } from '@/demo3d/still/PoseStill'

type Still = typeof PoseStill
let current: LazyExoticComponent<Still> | null = null

export function poseStill(): LazyExoticComponent<Still> {
  if (!current) {
    const c: LazyExoticComponent<Still> = lazy(() =>
      import('@/demo3d/still/PoseStill')
        .then((m) => ({ default: m.PoseStill }))
        .catch((err: unknown) => {
          if (current === c) current = null
          throw err
        }),
    )
    current = c
  }
  return current
}
