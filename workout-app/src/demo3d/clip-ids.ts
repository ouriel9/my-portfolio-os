/**
 * Registered clip ids as a tiny, dependency-free module. The app can import
 * this (e.g. to know whether an exercise has a demo) without pulling three.js
 * into the main bundle; `DemoCanvas` itself should be loaded with React.lazy.
 * Kept in sync with clips/registry.ts by validate.test.ts.
 */
export const CLIP_IDS = ['barbell-bench-press', 'rope-triceps-pushdown', 'leg-extension', 'idle-stand'] as const
export type ClipId = (typeof CLIP_IDS)[number]

export function hasClip(id: string | null | undefined): id is ClipId {
  return !!id && (CLIP_IDS as readonly string[]).includes(id)
}
