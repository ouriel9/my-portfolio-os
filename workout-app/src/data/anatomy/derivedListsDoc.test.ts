// @vitest-environment node
/**
 * Golden file: docs/v3-research/derived-lists.md (V3-SPEC §8.4, §17 decision 27).
 *
 *   WRITE_DERIVED_LISTS=1 npx vitest run src/data/anatomy/derivedListsDoc.test.ts   (rewrite)
 *   npx vitest run src/data/anatomy/derivedListsDoc.test.ts                         (check)
 */
import { describe, expect, it } from 'vitest'
import { LIBRARY } from '@/data/library'
import { TEMPLATES } from '@/data/programs'
import { common } from '@/i18n/common'
import type { MuscleId } from '@/core/types'
import { renderDerivedListsDoc } from './derivedListsDoc'

// Same pattern as src/demo3d/clip-phases.test.ts: read through Vite, write through node only on request.
const FILES = import.meta.glob<string>('../../../docs/v3-research/derived-lists.md', { eager: true, query: '?raw', import: 'default' })
const FILE_URL = new URL('../../../docs/v3-research/derived-lists.md', import.meta.url)

function render(): string {
  const tpl = TEMPLATES.find((t) => t.id === 'my-ab')
  if (!tpl) throw new Error('my-ab template missing')
  const p = tpl.build('en')
  return renderDerivedListsDoc({
    exercises: LIBRARY.map((e) => ({ id: e.id, name: e.name, primary: [...e.primary], secondary: [...e.secondary] })),
    muscleName: (m: MuscleId) => ({ he: common.he.muscles[m], en: common.en.muscles[m], fr: common.fr.muscles[m] }),
    program: {
      name: p.name,
      workouts: p.workouts.map((w) => ({ name: w.name, exercises: w.exercises.map((x) => ({ exerciseId: x.exerciseId, sets: x.sets })) })),
    },
  })
}

describe('docs/v3-research/derived-lists.md', () => {
  it('is generated from the data and up to date', async () => {
    const text = render()
    const env = (globalThis as { process?: { env: Record<string, string | undefined> } }).process?.env ?? {}
    if (env.WRITE_DERIVED_LISTS) {
      const fs = (await import(/* @vite-ignore */ 'node:fs' as string)) as { writeFileSync(path: string, data: string): void }
      // "/C:/…" on Windows: drop the slash before the drive letter.
      fs.writeFileSync(decodeURIComponent(FILE_URL.pathname).replace(/^\/([A-Za-z]:)/, '$1'), text)
      return
    }
    const have = Object.values(FILES)[0]
    expect(have, 'run WRITE_DERIVED_LISTS=1 npx vitest run src/data/anatomy/derivedListsDoc.test.ts').toBe(text)
  })

  it('carries no percentages and no personal data', () => {
    const text = render()
    expect(text).not.toMatch(/\d\s*%|MVIC/)
    expect(text).not.toMatch(/@[a-z0-9.-]+\.[a-z]{2,}/i)
  })
})
