// @vitest-environment node
/**
 * docs/research/cues/_clip-phases.json is the clips' segment table that the cue files' pose
 * `phase` values are picked from (docs/V2-CONTRACTS.md §3). It must match the clips: a retimed
 * clip moves its holds, and the cue diagrams that point into them would show the wrong moment.
 *
 * Regenerate after a retime (then tell content which phases moved, docs/v2-requests/clips.md):
 *   WRITE_CLIP_PHASES=1 npx vitest run src/demo3d/clip-phases.test.ts
 */
import { describe, expect, it } from 'vitest'
import { listClips } from './clips/registry'

const COMMENT =
  'Reference for pose-diagram `phase` values (generated from src/demo3d/clips; regenerate with `WRITE_CLIP_PHASES=1 npx vitest run src/demo3d/clip-phases.test.ts` after a retime, and re-check with the dev harness). phase = normalised clip time t in [0,1) passed to clip.frame(t); one loop = one rep. t=0 is the START position of the rep (where the loop begins/ends). Each entry lists the clip\'s segments: `at` = segment start time, `key` = label, `kind` = eccentric | concentric | pause. The TURNAROUND position (other end of the range of motion) is held from phases[1].at to phases[2].at. For a still of a held position pick the middle of a pause segment; for mid-range pick the middle of a moving segment (motion is eased, so mid-time is roughly mid-range).'

const round = (x: number, d: number) => Math.round(x * 10 ** d) / 10 ** d

/** The file's content, exactly as it is written (1-space JSON, trailing newline). */
export function clipPhasesJson(): string {
  const out: Record<string, unknown> = { _comment: COMMENT }
  for (const clip of listClips()) {
    if (clip.id === 'idle-stand') continue
    out[clip.id] = {
      durationSec: round(clip.durationSec, 3),
      phases: clip.phases.map((p) => ({ at: round(p.at, 3), key: p.key, kind: p.kind })),
    }
  }
  return JSON.stringify(out, null, 1) + '\n'
}

const FILES = import.meta.glob<string>('../../docs/research/cues/_clip-phases.json', { eager: true, query: '?raw', import: 'default' })
const FILE_URL = new URL('../../docs/research/cues/_clip-phases.json', import.meta.url)

describe('docs/research/cues/_clip-phases.json', () => {
  it('matches the registered clips', async () => {
    const want = clipPhasesJson()
    const env = (globalThis as { process?: { env: Record<string, string | undefined> } }).process?.env ?? {}
    if (env.WRITE_CLIP_PHASES) {
      const fs = (await import(/* @vite-ignore */ 'node:fs' as string)) as { writeFileSync(path: string, data: string): void }
      fs.writeFileSync(decodeURIComponent(FILE_URL.pathname).replace(/^\/([A-Za-z]:)/, '$1'), want) // '/C:/…' on Windows
      return
    }
    const have = Object.values(FILES)[0]
    expect(have, 'run WRITE_CLIP_PHASES=1 npx vitest run src/demo3d/clip-phases.test.ts').toBe(want)
  })

  it('every segment starts inside [0, 1)', () => {
    for (const clip of listClips()) {
      for (const p of clip.phases) {
        expect(p.at).toBeGreaterThanOrEqual(0)
        expect(p.at).toBeLessThan(1)
      }
    }
  })
})
