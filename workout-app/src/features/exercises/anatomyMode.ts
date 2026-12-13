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

/**
 * The mode a viewer shows. A viewer that is told how to open (`openOn`: the focus demo sheet and the
 * details viewer open on Clay, the whole figure doing the movement) shows that until the person picks
 * a mode in it; the saved preference is neither read nor written then, so it keeps deciding how the
 * exercise page opens. Without `openOn` the saved mode (the work map by default) decides.
 */
export function resolveViewerMode(openOn: ViewerMode | undefined, saved: ViewerMode, picked: ViewerMode | null): ViewerMode {
  return openOn ? (picked ?? openOn) : saved
}

/** The mode to show and a setter. Without `openOn` the choice is remembered per device; with it, it holds for this viewer only. */
export function useAnatomyMode(openOn?: ViewerMode): [ViewerMode, (mode: ViewerMode) => void] {
  const [saved, setSaved] = useState<ViewerMode>(() => readAnatomyMode())
  const [picked, setPicked] = useState<ViewerMode | null>(null)
  const set = useCallback(
    (m: ViewerMode) => {
      if (openOn) {
        setPicked(m)
        return
      }
      setSaved(m)
      writeAnatomyMode(m)
    },
    [openOn],
  )
  return [resolveViewerMode(openOn, saved, picked), set]
}
