/**
 * Clip registry. Add new clips to CLIPS (one file per clip in this folder).
 */
import type { AnyClip } from './types'
import { idleStand } from './idle-stand'
import { barbellBenchPress } from './barbell-bench-press'
import { ropeTricepsPushdown } from './rope-triceps-pushdown'
import { legExtension } from './leg-extension'
import { BATCH_1 } from './batch-1'
import { BATCH_2 } from './batch-2'
import { BATCH_3 } from './batch-3'
import { BATCH_4 } from './batch-4'
import { BATCH_5 } from './batch-5'
import { BATCH_6 } from './batch-6'

const CLIPS: AnyClip[] = [
  barbellBenchPress,
  ropeTricepsPushdown,
  legExtension,
  idleStand,
  ...BATCH_1,
  ...BATCH_2,
  ...BATCH_3,
  ...BATCH_4,
  ...BATCH_5,
  ...BATCH_6,
]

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
