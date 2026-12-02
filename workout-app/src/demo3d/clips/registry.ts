/**
 * Clip registry. Add new clips to CLIPS (one file per clip in this folder).
 */
import type { AnyClip } from './types'
import { idleStand } from './idle-stand'
import { barbellBenchPress } from './barbell-bench-press'
import { ropeTricepsPushdown } from './rope-triceps-pushdown'
import { legExtension } from './leg-extension'

const CLIPS: AnyClip[] = [barbellBenchPress, ropeTricepsPushdown, legExtension, idleStand]

const byId = new Map<string, AnyClip>(CLIPS.map((c) => [c.id, c]))

/** Look up a clip by id. */
export function getClip(id: string): AnyClip | undefined {
  return byId.get(id)
}

/** All registered clip ids, in registration order. */
export function listClipIds(): string[] {
  return [...byId.keys()]
}

/** All registered clips. */
export function listClips(): AnyClip[] {
  return [...byId.values()]
}

/** Register a clip at runtime (dev tools / tests). Throws on duplicate ids. */
export function registerClip(clip: AnyClip): void {
  if (byId.has(clip.id)) throw new Error(`duplicate clip id ${clip.id}`)
  byId.set(clip.id, clip)
}
