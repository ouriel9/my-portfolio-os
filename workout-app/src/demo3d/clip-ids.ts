/**
 * Registered clip ids as a tiny, dependency-free module. The app can import
 * this (e.g. to know whether an exercise has a demo) without pulling three.js
 * into the main bundle; `DemoCanvas` itself should be loaded with React.lazy.
 * Kept in sync with clips/registry.ts by validate.test.ts.
 */
import { BATCH_1_IDS } from './clip-ids-batches/batch-1'
import { BATCH_2_IDS } from './clip-ids-batches/batch-2'
import { BATCH_3_IDS } from './clip-ids-batches/batch-3'
import { BATCH_4_IDS } from './clip-ids-batches/batch-4'
import { BATCH_5_IDS } from './clip-ids-batches/batch-5'
import { BATCH_6_IDS } from './clip-ids-batches/batch-6'

export const CLIP_IDS: readonly string[] = [
  'barbell-bench-press',
  'rope-triceps-pushdown',
  'leg-extension',
  'idle-stand',
  ...BATCH_1_IDS,
  ...BATCH_2_IDS,
  ...BATCH_3_IDS,
  ...BATCH_4_IDS,
  ...BATCH_5_IDS,
  ...BATCH_6_IDS,
]
export type ClipId = string

export function hasClip(id: string | null | undefined): id is ClipId {
  return !!id && CLIP_IDS.includes(id)
}
