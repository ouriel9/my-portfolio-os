// Converts docs/research/exercises-*.json (research output) into
// src/data/exercises.generated.ts, merging the v2 cue files docs/research/cues/<id>.json
// (richCues + setupCard; names starting with "_" are skipped). Format: docs/V2-CONTRACTS.md §3.
// 3.2 (D74): the French text comes from docs/research/fr/<id>.json (a path → text map, see
// scripts/fr-content.mjs) and the French name from src/data/namesFr.ts; every { he, en } gets its
// `fr`, and a missing or extra French entry is a problem.
//
//   node scripts/build-exercises.mjs           validate + write (exit 1 if any file has problems;
//                                              invalid cue files are left out of the output)
//   node scripts/build-exercises.mjs --check   validate every cue file, write nothing
import { readFileSync, writeFileSync, existsSync, readdirSync } from 'node:fs'
import { validateCueFile } from './cue-rules.mjs'
import { applyFrench } from './fr-content.mjs'
import { NAMES_FR } from '../src/data/namesFr.ts'

const CHECK = process.argv.includes('--check')
const CUES_DIR = 'docs/research/cues'

const FILES = ['exercises-a', 'exercises-b', 'exercises-staples'].map((f) => `docs/research/${f}.json`)
const MUSCLES = new Set(['chest','upper-chest','front-delts','side-delts','rear-delts','triceps','biceps','brachialis','forearms','lats','upper-back','traps','lower-back','abs','obliques','glutes','abductors','adductors','quads','hamstrings','calves','hip-flexors'])

const out = []
const problems = []
for (const f of FILES) {
  if (!existsSync(f)) { problems.push(`missing ${f}`); continue }
  const { exercises } = JSON.parse(readFileSync(f, 'utf8'))
  for (const e of exercises) {
    const muscles = (arr) => (arr ?? []).filter((m) => {
      if (!MUSCLES.has(m)) { problems.push(`${e.id}: unknown muscle ${m}`); return false }
      return true
    })
    const range = String(e.rep_range ?? '8-12').match(/(\d+)\D+(\d+)/)
    const clean = (a) => (a ?? []).map((s) => String(s).trim()).filter(Boolean)
    out.push({
      id: e.id,
      name: { he: e.name_he.trim(), en: e.name_en.trim() },
      aliases: { he: clean(e.aliases_he), en: clean(e.aliases_en) },
      category: e.category === 'compound' ? 'compound' : 'isolation',
      primary: muscles(e.primary_muscles),
      secondary: muscles(e.secondary_muscles).filter((m) => !(e.primary_muscles ?? []).includes(m)),
      repRange: range ? [Number(range[1]), Number(range[2])] : [8, 12],
      restSec: Number(e.rest_seconds) || 90,
      incrementKg: Number(e.weight_increment_kg) || 2.5,
      content: {
        setup: { he: clean(e.setup_he), en: clean(e.setup_en) },
        execution: { he: clean(e.execution_he), en: clean(e.execution_en) },
        cues: { he: clean(e.cues_he), en: clean(e.cues_en) },
        mistakes: { he: clean(e.mistakes_he), en: clean(e.mistakes_en) },
        breathing: e.breathing_en ? { he: e.breathing_he ?? '', en: e.breathing_en } : undefined,
        notes: e.notes_en ? { he: e.notes_he ?? '', en: e.notes_en } : undefined,
        tempo: e.tempo ? { he: e.tempo_he ?? '', en: e.tempo } : undefined,
        sources: e.sources ?? [],
      },
    })
  }
}
// ── v2 cue files ──
const names = JSON.parse(readFileSync(`${CUES_DIR}/_pose-names.json`, 'utf8'))
const ctx = {
  exerciseIds: out.map((e) => e.id),
  poseTargets: [...names.joints, ...names.landmarks],
  angleJoints: names.angleJoints,
  muscles: names.muscles,
}
const cueProblems = []
let merged = 0
let valid = 0
const cueFiles = existsSync(CUES_DIR) ? readdirSync(CUES_DIR).filter((f) => f.endsWith('.json') && !f.startsWith('_')).sort() : []
for (const f of cueFiles) {
  const fileId = f.replace(/\.json$/, '')
  let file
  try {
    file = JSON.parse(readFileSync(`${CUES_DIR}/${f}`, 'utf8'))
  } catch (err) {
    cueProblems.push(`${fileId}: invalid JSON (${err.message})`)
    continue
  }
  const found = validateCueFile(file, { ...ctx, fileId })
  if (found.length) {
    cueProblems.push(...found)
    continue
  }
  valid++
  const ex = out.find((e) => e.id === file.id)
  ex.content.richCues = file.cues
  if (file.setupCard) ex.content.setupCard = file.setupCard
  if (file.sources?.length) ex.content.sources = [...new Set([...(ex.content.sources ?? []), ...file.sources])]
  merged++
}
const missing = out.filter((e) => !e.content.richCues).map((e) => e.id)

// ── 3.2: French (D74) ──
const frProblems = []
for (const ex of out) {
  const file = `docs/research/fr/${ex.id}.json`
  const fr = existsSync(file) ? JSON.parse(readFileSync(file, 'utf8')) : null
  if (!fr) frProblems.push(`${ex.id}: missing ${file}`)
  if (!NAMES_FR[ex.id]) frProblems.push(`${ex.id}: no French name in src/data/namesFr.ts`)
  frProblems.push(...applyFrench(ex, fr ?? {}, NAMES_FR[ex.id] ?? ex.name.en).map((p) => `${ex.id}: ${p}`))
}
problems.push(...frProblems)

if (CHECK) {
  console.log(`checked ${cueFiles.length} cue file(s): ${valid} ok, ${cueFiles.length - valid} with problems`)
  if (missing.length) console.log(`exercises without a valid cue file (${missing.length}): ${missing.join(', ')}`)
  if (problems.length) console.log('exercise problems:\n' + problems.join('\n'))
  if (cueProblems.length) console.log('cue problems:\n' + cueProblems.join('\n'))
  process.exit(problems.length || cueProblems.length ? 1 : 0)
}

const ts = `/* eslint-disable */
// AUTO-GENERATED by scripts/build-exercises.mjs from docs/research/exercises-*.json and docs/research/cues/*.json — do not edit by hand.
// (Biomechanical motion descriptions used to author the 3D clips stay in docs/research, not in the app bundle.)
import type { ExerciseContent, LocalizedList, LocalizedText, MuscleId } from '@/core/types'

export interface GeneratedExercise {
  id: string
  name: LocalizedText
  aliases: LocalizedList
  category: 'compound' | 'isolation'
  primary: MuscleId[]
  secondary: MuscleId[]
  repRange: [number, number]
  restSec: number
  incrementKg: number
  content: ExerciseContent
}

export const GENERATED_EXERCISES: GeneratedExercise[] = ${JSON.stringify(out, null, 2)}
`
writeFileSync('src/data/exercises.generated.ts', ts)
console.log(`wrote ${out.length} exercises (${merged} with rich cues)`)
if (missing.length) console.log(`without rich cues (${missing.length}): ${missing.join(', ')}`)
if (problems.length) console.log('problems:\n' + problems.join('\n'))
if (cueProblems.length) console.log('cue problems (files left out):\n' + cueProblems.join('\n'))
if (problems.length || cueProblems.length) process.exitCode = 1
