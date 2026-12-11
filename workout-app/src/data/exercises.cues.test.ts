/**
 * v2 rich cues + setup cards (docs/V2-CONTRACTS.md §3). The same rules as
 * `node scripts/build-exercises.mjs --check` (shared module scripts/cue-rules.mjs), applied to
 * the generated data, plus drift checks between the script's copies and the TS sources.
 *
 * REQUIRE_ALL: every library exercise has a valid cue file (all 44 do since v2). Set it to false
 * only while a new exercise's cue file is being written; then a missing file is listed, not failed.
 * The pose-diagram rules that need the clips (`chest`, the arrow frame) are in
 * exercises.diagrams.test.ts.
 */
import { describe, expect, it } from 'vitest'
import {
  ANGLE_SUBJECTS,
  ARROW_DIRS,
  DIAGRAM_KINDS,
  LEVEL_AT,
  MUSCLES,
  PATH_SHAPES,
  POSE_VIEWS,
  PULLEY_HEIGHTS,
  type DiagramSpec,
} from '@/core/types'
import { listClipIds } from '@/demo3d/clips/registry'
import { ANGLE_JOINTS, POSE_JOINTS, POSE_LANDMARKS, POSE_TARGETS } from '@/demo3d/rig/landmarks'
import * as rules from '../../scripts/cue-rules.mjs'
import { GENERATED_EXERCISES } from './exercises.generated'

const REQUIRE_ALL = true

// Every JSON file in docs/research/cues, parsed (Vite glob: no Node APIs in app-typed tests).
const FILES = import.meta.glob<Record<string, unknown>>('../../docs/research/cues/*.json', { eager: true, import: 'default' })
const fileName = (path: string) => path.split('/').pop()!
// eslint-disable-next-line @typescript-eslint/no-explicit-any
const readJson = (name: string): any => {
  const hit = Object.entries(FILES).find(([path]) => fileName(path) === name)
  if (!hit) throw new Error(`missing docs/research/cues/${name}`)
  return structuredClone(hit[1])
}

const ctx = {
  exerciseIds: GENERATED_EXERCISES.map((e) => e.id),
  poseTargets: POSE_TARGETS,
  angleJoints: ANGLE_JOINTS,
  muscles: MUSCLES,
}

describe('cue rules stay in sync with the app types', () => {
  it('enum lists match src/core/types.ts', () => {
    expect(rules.PULLEY_HEIGHTS).toEqual([...PULLEY_HEIGHTS])
    expect(rules.POSE_VIEWS).toEqual([...POSE_VIEWS])
    expect(rules.ARROW_DIRS).toEqual([...ARROW_DIRS])
    expect(rules.LEVEL_AT).toEqual([...LEVEL_AT])
    expect(rules.ANGLE_SUBJECTS).toEqual([...ANGLE_SUBJECTS])
    expect(rules.PATH_SHAPES).toEqual([...PATH_SHAPES])
    expect(rules.DIAGRAM_KINDS).toEqual([...DIAGRAM_KINDS])
  })

  it('docs/research/cues/_pose-names.json matches the rig', () => {
    const names = readJson('_pose-names.json')
    expect(names.joints).toEqual([...POSE_JOINTS])
    expect(names.landmarks).toEqual([...POSE_LANDMARKS])
    expect(names.angleJoints).toEqual([...ANGLE_JOINTS])
    expect(names.muscles).toEqual([...MUSCLES])
  })
})

describe('cue rules', () => {
  it('counts sentences in both scripts', () => {
    expect(rules.countSentences('Grip it. Pull it! Done? Yes.')).toBe(4)
    expect(rules.countSentences('Use 1.5× shoulder width. Then stop.')).toBe(2)
    expect(rules.countSentences('לשבת זקוף. לנשום.')).toBe(2)
  })

  it('the example file is valid', () => {
    expect(rules.validateCueFile(readJson('_example.json'), ctx)).toEqual([])
  })

  it('catches the mistakes it is meant to catch', () => {
    const ex = readJson('_example.json')
    const cue = ex.cues[0]
    const bad = {
      id: 'cable-reverse-fly',
      extra: 1,
      cues: [
        { ...cue, text: { he: 'א'.repeat(91), en: 'ok' } },
        { ...cue, detail: { he: 'משפט אחד בלבד', en: 'Only one sentence' } },
        { ...cue, id: 'dup', diagram: { kind: 'pose', phase: 1.2, view: 'left', highlight: ['lKneecap'], overlays: [{ type: 'angle', joint: 'pelvis' }] } },
        { ...cue, id: 'dup', diagram: { kind: 'pulley', height: 'waist', towers: 3 } },
        { ...cue, id: 'x', text: { he: 'עברית', en: 'English' }, diagram: { kind: 'compare', good: { kind: 'compare' }, bad: { kind: 'path', shape: 'zigzag', label: { he: 'א', en: 'a' } }, goodLabel: { he: 'כן', en: 'yes' }, badLabel: { he: 'לא' } } },
        { ...cue, id: 'Not Kebab', text: { he: 'English only', en: 'עברית' } },
      ],
    }
    const problems = rules.validateCueFile(bad, ctx).join('\n')
    for (const expected of [
      'unknown key "extra"',
      '.text.he: 91 chars',
      '1 sentence(s)',
      'duplicate id "dup"',
      'phase: 1.2',
      'view: "left"',
      'unknown joint/landmark/muscle "lKneecap"',
      'overlays[0].joint: "pelvis"',
      'height: "waist"',
      'towers: must be 1 or 2',
      'cannot contain another compare',
      'shape: "zigzag"',
      'badLabel.en: missing',
      'is not a kebab-case id',
      'has letters but no Hebrew ones',
      'contains Hebrew letters',
    ])
      expect(problems).toContain(expected)
    expect(rules.validateCueFile({ ...ex, id: 'no-such-exercise' }, ctx).join('\n')).toContain('is not an exercise id')
    expect(rules.validateCueFile(ex, { ...ctx, fileId: 'pec-deck' }).join('\n')).toContain('does not match the file name')
    expect(rules.validateCueFile({ ...ex, cues: ex.cues.slice(0, 5) }, ctx).join('\n')).toContain('5 cues (need 6–10)')
  })
})

describe('generated rich cues', () => {
  const withCues = GENERATED_EXERCISES.filter((e) => e.content.richCues)

  it('every merged cue file passes the rules', () => {
    const problems = withCues.flatMap((e) =>
      rules.validateCueFile({ id: e.id, cues: e.content.richCues, ...(e.content.setupCard ? { setupCard: e.content.setupCard } : {}) }, { ...ctx, fileId: e.id }),
    )
    expect(problems).toEqual([])
  })

  it('pose diagrams only appear where a 3D clip exists', () => {
    const hasPose = (d: DiagramSpec | undefined): boolean => !!d && (d.kind === 'pose' || (d.kind === 'compare' && (hasPose(d.good) || hasPose(d.bad))))
    // A library exercise's clip has the same id (data/library: animation = id).
    const clips = new Set(listClipIds())
    const orphans = withCues.filter((e) => !clips.has(e.id) && e.content.richCues!.some((c) => hasPose(c.diagram))).map((e) => e.id)
    expect(orphans).toEqual([])
  })

  it(REQUIRE_ALL ? 'every exercise has rich cues' : 'lists exercises still without rich cues (lenient)', () => {
    const missing = GENERATED_EXERCISES.filter((e) => !e.content.richCues).map((e) => e.id)
    if (REQUIRE_ALL) expect(missing).toEqual([])
    else expect(missing.length).toBeLessThanOrEqual(GENERATED_EXERCISES.length)
  })

  it('every cue file on disk names a real exercise', () => {
    const files = Object.keys(FILES).map(fileName).filter((f) => !f.startsWith('_'))
    const ids = new Set(ctx.exerciseIds)
    expect(files.map((f) => f.replace(/\.json$/, '')).filter((id) => !ids.has(id))).toEqual([])
  })
})
