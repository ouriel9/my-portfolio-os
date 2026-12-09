/**
 * The 3D viewer's look (V3-SPEC §8.1, §10.3 row 27): Clay, Muscles or Work map, remembered per device in
 * localStorage. Since phase 5 (V3-SPEC §3: every muscle of the atlas is drawn) the work map is the
 * default; an explicit choice, Clay included, is remembered and always wins. Storage can be missing or
 * throw (private mode, blocked site data); the viewer then simply starts on the work map.
 */
import { useCallback, useState } from 'react'

export const ANATOMY_MODE_KEY = 'forma.demo3d.mode'
export const ANATOMY_MODES = ['clay', 'muscles', 'work'] as const
export type ViewerMode = (typeof ANATOMY_MODES)[number]
export const DEFAULT_ANATOMY_MODE: ViewerMode = 'work'

export const isViewerMode = (v: unknown): v is ViewerMode => typeof v === 'string' && (ANATOMY_MODES as readonly string[]).includes(v)

type StorageLike = Pick<Storage, 'getItem' | 'setItem'>

function storage(): StorageLike | null {
  try {
    return typeof localStorage === 'undefined' ? null : localStorage
  } catch {
    return null
  }
}

export function readAnatomyMode(s: StorageLike | null = storage()): ViewerMode {
  try {
    const v = s?.getItem(ANATOMY_MODE_KEY)
    return isViewerMode(v) ? v : DEFAULT_ANATOMY_MODE
  } catch {
    return DEFAULT_ANATOMY_MODE
  }
}

export function writeAnatomyMode(mode: ViewerMode, s: StorageLike | null = storage()): void {
  try {
    s?.setItem(ANATOMY_MODE_KEY, mode)
  } catch {
    /* not remembered: the choice still holds for this viewer */
  }
}

/** The remembered mode and a setter that remembers the new one. */
export function useAnatomyMode(): [ViewerMode, (mode: ViewerMode) => void] {
  const [mode, setMode] = useState<ViewerMode>(() => readAnatomyMode())
  const set = useCallback((m: ViewerMode) => {
    setMode(m)
    writeAnatomyMode(m)
  }, [])
  return [mode, set]
}
