/**
 * Renders `docs/v3-research/derived-lists.md`: the derived primary / secondary lists against today's,
 * for the owner to read before turning on "Count volume from the work map" (V3-SPEC §8.4, §17
 * decision 27). Generated, never edited by hand:
 *
 *   WRITE_DERIVED_LISTS=1 npx vitest run src/data/anatomy/derivedListsDoc.test.ts
 *
 * The same test fails when the file is stale. Not imported by the app.
 */
import type { LocalizedText, MuscleId } from '@/core/types'
import {
  ADDITIONAL_CHANGES,
  allListChanges,
  derivedListsFor,
  setCredits,
  SPEC_CHANGES,
  type ExplainedChange,
  type ListRole,
} from './derived'
import { MUSCLE_DEFS } from './muscles'
import { REGIONS } from './regions'
import { SOURCES } from './sources'
import { DEFAULT_WORK_MAPS, clipWorkMap } from './workMaps'
import type { RegionalWorkMap } from './workMap'

export interface DocExercise {
  id: string
  name: LocalizedText
  primary: MuscleId[]
  secondary: MuscleId[]
}

export interface DocInput {
  exercises: readonly DocExercise[]
  muscleName: (m: MuscleId) => LocalizedText
  /** The bundled A/B program: workouts with their planned sets per exercise. */
  program: { name: string; workouts: { name: string; exercises: { exerciseId: string; sets: number }[] }[] }
}

/** Levels set differently from [reg §5], where its §5 and §7 disagree and only C/D evidence decides. */
const ALIGNMENTS: readonly [exerciseId: string, change: string, why: string][] = [
  ['face-pull', 'posterior cuff 2 → 3; middle trapezius 3 → 2', 'keeps upper back primary and traps secondary (finish in external rotation; no face-pull study)'],
  ['seated-cable-row', 'middle trapezius 3 → 2 (graded B); biceps 1 → 2', 'the HD-EMG study found more trapezius with a WIDE grip; biceps stays secondary as today'],
  ['seated-dumbbell-curl', 'brachioradialis 1 → 2', 'a substantial elbow flexor in every grip (kleiber2015); forearms stay secondary'],
  ['preacher-curl-machine', 'brachioradialis 1 → 2', 'as above'],
  ['barbell-curl', 'brachioradialis 1 → 2', 'as above'],
  ['back-extension-45', 'adductor magnus 2 → 1', 'mechanics only; the back extension does not start counting adductors'],
  ['side-back-extension', 'quadratus lumborum 3 → 2', 'reasoning only; lower back stays secondary'],
  ['conventional-deadlift', 'adductor magnus 3 → 2; rhomboids 1 → 2 (isometric)', 'mechanics only; adductors stay secondary, upper back stays secondary like the middle trapezius'],
  ['standing-overhead-press', 'clavicular pectoral part 1 → 2', 'a shoulder flexor early in the press; upper chest stays secondary'],
  ['seated-dumbbell-shoulder-press', 'clavicular pectoral part 1 → 2', 'as above'],
  ['barbell-bent-over-row', 'middle trapezius 3 → 2; biceps 1 → 2', 'reasoning only; traps and biceps stay secondary'],
  ['one-arm-dumbbell-row', 'rhomboids 2 → 3; biceps 1 → 2', 'reasoning only; upper back stays primary, biceps secondary'],
  ['cable-crossover', 'anterior deltoid 1 → 2', 'reasoning only, as in the pec deck; front delts stay secondary'],
  ['hanging-leg-raise', 'rectus femoris 2 → 1', 'works as a hip flexor here; as a quadriceps region it would start counting quads'],
  ['pull-up', 'abdominal pectoral part 2 → 1', 'one EMG study; chest stays out of the pull-up'],
]

/** Grades and flags the build pass changed after the source spot-check (see `sources.ts` recheck). */
const GRADE_CHANGES: readonly [where: string, change: string][] = [
  ['barbell-back-squat, rectus femoris (level 1)', 'marked contested; kojic2022 shows a small rectus femoris gain and no between-muscle difference, so it no longer counts as support for "squats do not train the rectus femoris". The row stays A on kubo2019, ejap2026SquatLe and zabaletaKorta2021.'],
  ['pec-deck, clavicular part (level 2)', 'C (reasoning): the 12-week trial found both parts grew about equally, so the pec is drawn uniform by default.'],
  ['rope-triceps-pushdown, long head (level 2)', 'C (muscle-length reasoning): in maeo2023 the long head still grew most in this position, so the triceps is drawn uniform by default.'],
  ['back-extension-45, semimembranosus (level 3)', 'C: the semimembranosus result of bourne2017 is not in its abstract.'],
  ['leg-press, gluteus maximus and adductor magnus (level 2)', 'C: seen only in a secondary summary of maeoKeLp.'],
  ['hip-abduction-machine, upper gluteus maximus', 'stays B; the regional result (attarieh2026) is now seen in an abstract extract, not only a secondary summary. The seated machine is still an extrapolation from a standing cable.'],
  ['incline presses, clavicular part', 'stays B and contested; jek2022 is now read as contesting the acute incline shift.'],
  ['romanian-deadlift, semimembranosus', 'stays B; the head-specific result of morin2025 was not visible in this pass\'s extract (the research pass saw it).'],
]

const roleLabel = (r: ListRole) => (r === 'primary' ? 'primary' : r === 'secondary' ? 'secondary' : 'not counted')
const both = (t: LocalizedText) => `${t.he} / ${t.en}`
const list = (ms: readonly MuscleId[]) => (ms.length ? ms.join(', ') : '—')
const fmt = (n: number) => (Number.isInteger(n) ? String(n) : n.toFixed(1))

function credits(lists: { primary: MuscleId[]; secondary: MuscleId[] }): Map<MuscleId, number> {
  const out = new Map<MuscleId, number>()
  for (const m of lists.secondary) out.set(m, 0.5)
  for (const m of lists.primary) out.set(m, 1)
  return out
}

function changeTable(rows: readonly ExplainedChange[], input: DocInput): string[] {
  const name = new Map(input.exercises.map((e) => [e.id, e.name]))
  const out = ['| Exercise | Muscle | Today | From the map | Why |', '|---|---|---|---|---|']
  for (const c of rows) {
    const ex = name.get(c.exerciseId)
    out.push(
      `| ${ex ? both(ex) : c.exerciseId} | ${both(input.muscleName(c.muscle))} | ${roleLabel(c.from)} | ${roleLabel(c.to)} | ${c.reason.he}<br>${c.reason.en} |`,
    )
  }
  return out
}

function rowGrade(m: RegionalWorkMap) {
  return `${m.evidence}${m.contested ? ' (contested)' : ''}`
}

export function renderDerivedListsDoc(input: DocInput): string {
  const changes = allListChanges(input.exercises)
  const changed = new Set(changes.map((c) => c.exerciseId))
  const L: string[] = []
  L.push('# Derived muscle lists: today vs the work map')
  L.push('')
  L.push('*Generated from `src/data/anatomy` (`workMaps.ts`, `derived.ts`) by')
  L.push('`WRITE_DERIVED_LISTS=1 npx vitest run src/data/anatomy/derivedListsDoc.test.ts`. Do not edit by hand:')
  L.push('the same test fails when this file no longer matches the data.*')
  L.push('')
  L.push('## תקציר לבעלים')
  L.push('')
  L.push('המתג "ספירת נפח לפי מפת העבודה" (הגדרות → אימון) כבוי. כשהוא כבוי, הנפח השבועי נספר כמו היום. כשהוא')
  L.push('פועל, הרשימות "עיקרי" ו"משני" של כל תרגיל נגזרות ממפת העבודה: שריר שאזור שלו ברמה 3 הוא עיקרי (סט')
  L.push('שלם), שריר שהרמה הגבוהה שלו 2 הוא משני (חצי סט), ורמה 1 מוצגת אבל לא נספרת. הנפח מחושב בכל קריאה,')
  L.push('ולכן גם שבועות קודמים יוצגו לפי הרשימות החדשות.')
  L.push('')
  L.push(`- ${input.exercises.length - changed.size} מתוך ${input.exercises.length} התרגילים שומרים על הרשימות של היום; ${changed.size} משתנים.`)
  L.push(`- ${SPEC_CHANGES.length} שינויים מופיעים במפרט (V3-SPEC §8.4), וכולם משוחזרים.`)
  L.push(`- ${ADDITIONAL_CHANGES.length} שינויים נוספים לא מופיעים במפרט. הם נובעים מהנתונים או מכללי הרמות, וצריך לקרוא גם אותם לפני הפעלת המתג.`)
  L.push('- כל שינוי, עם הסיבה בעברית ובאנגלית, מופיע בטבלאות שלמטה.')
  L.push('')
  L.push('## Summary')
  L.push('')
  L.push('Level 3 = primary (1 set), level 2 = secondary (0.5 set), level 1 = drawn, never counted (V3-SPEC X5,')
  L.push('D16). The switch `volumeFromWorkMap` is off by default (§17 decision 27); with it on, the derived lists')
  L.push('replace today\'s lists wherever weekly volume is counted, past weeks included (volume is computed on read).')
  L.push('Custom exercises keep their own lists.')
  L.push('')
  L.push(`- ${input.exercises.length - changed.size} of ${input.exercises.length} library exercises keep today's lists; ${changed.size} change.`)
  L.push(`- ${SPEC_CHANGES.length} changes are the ones V3-SPEC §8.4 lists: all reproduced.`)
  L.push(`- ${ADDITIONAL_CHANGES.length} further changes are not in §8.4. [reg §7] said "everything not listed derives to the same`)
  L.push('  lists as today", but its own §5 table did not. Where only C/D evidence decided, the level was aligned to keep')
  L.push('  today\'s list (last section); the changes below are the ones the evidence (A/B) or the X5 level rules support.')
  L.push('')
  L.push('## Changes listed in V3-SPEC §8.4')
  L.push('')
  L.push(...changeTable(SPEC_CHANGES, input))
  L.push('')
  L.push('## Further changes (not in V3-SPEC §8.4)')
  L.push('')
  L.push(...changeTable(ADDITIONAL_CHANGES, input))
  L.push('')

  // Program volume
  L.push(`## Planned sets per muscle: one A + one B of the bundled program "${input.program.name}"`)
  L.push('')
  L.push('Every planned set counted as a hard set, fractional rule. A week with two A and two B doubles these.')
  L.push('')
  const today = new Map<MuscleId, number>()
  const mapped = new Map<MuscleId, number>()
  const byId = new Map(input.exercises.map((e) => [e.id, e]))
  for (const w of input.program.workouts) {
    for (const pe of w.exercises) {
      const ex = byId.get(pe.exerciseId)
      if (!ex) continue
      const d = derivedListsFor(ex.id) ?? { primary: ex.primary, secondary: ex.secondary }
      for (const [m, c] of credits(ex)) today.set(m, (today.get(m) ?? 0) + c * pe.sets)
      for (const [m, c] of credits(d)) mapped.set(m, (mapped.get(m) ?? 0) + c * pe.sets)
    }
  }
  const muscles = [...new Set([...today.keys(), ...mapped.keys()])].sort(
    (a, b) => (mapped.get(b) ?? 0) - (mapped.get(a) ?? 0) || a.localeCompare(b),
  )
  L.push('| Muscle | Today | From the map | Difference |')
  L.push('|---|---|---|---|')
  for (const m of muscles) {
    const t = today.get(m) ?? 0
    const n = mapped.get(m) ?? 0
    const diff = n - t
    L.push(`| ${both(input.muscleName(m))} | ${fmt(t)} | ${fmt(n)} | ${diff === 0 ? '—' : (diff > 0 ? '+' : '−') + fmt(Math.abs(diff))} |`)
  }
  L.push('')

  // Every exercise
  L.push('## All library exercises')
  L.push('')
  L.push('Variant = the set-up the 3D clip shows (`clipVariants.ts`). Row grade (X6): A ≥ 2 longitudinal trials agree;')
  L.push('B one regional trial or consistent acute data plus mechanics; C one EMG study, extrapolation or mechanics only.')
  L.push('')
  L.push('| Exercise | Variant | Today primary | Today secondary | Map primary | Map secondary | Row grade | Changed |')
  L.push('|---|---|---|---|---|---|---|---|')
  for (const ex of input.exercises) {
    const m = clipWorkMap(ex.id)
    const d = m ? derivedListsFor(ex.id) : null
    L.push(
      `| ${ex.name.en} (\`${ex.id}\`) | ${m ? m.variant : '—'} | ${list(ex.primary)} | ${list(ex.secondary)} | ${d ? list(d.primary) : '—'} | ${d ? list(d.secondary) : '—'} | ${m ? rowGrade(m) : '—'} | ${changed.has(ex.id) ? 'yes' : ''} |`,
    )
  }
  L.push('')

  // Credits sanity: every default map, the muscles it credits
  L.push('## Volume credit per hard set, from the map')
  L.push('')
  L.push('| Exercise | 1 set | 0.5 set |')
  L.push('|---|---|---|')
  for (const m of DEFAULT_WORK_MAPS) {
    const credit = Object.entries(setCredits(m)) as [MuscleId, number][]
    const full = credit.filter(([, c]) => c === 1).map(([mu]) => mu)
    const half = credit.filter(([, c]) => c === 0.5).map(([mu]) => mu)
    L.push(`| \`${m.exerciseId}\` | ${list(full)} | ${list(half)} |`)
  }
  L.push('')

  // Departures from [reg §5]
  L.push('## Where the map departs from [reg §5]')
  L.push('')
  L.push('### Levels aligned to today\'s lists (only C/D evidence decided)')
  L.push('')
  L.push('| Exercise | Level change against [reg §5] | Why |')
  L.push('|---|---|---|')
  for (const [id, change, why] of ALIGNMENTS) L.push(`| \`${id}\` | ${change} | ${why} |`)
  L.push('')
  L.push('### Grades and flags changed by the source spot-check (9 December 2026)')
  L.push('')
  L.push('PubMed and PMC answered with a bot-check page from this sandbox, so the spot-check read search-engine')
  L.push('extracts of the abstracts. Each source\'s own note is its `recheck` field in `sources.ts`.')
  L.push('')
  for (const [where, change] of GRADE_CHANGES) L.push(`- **${where}:** ${change}`)
  L.push('')
  L.push('Sources re-checked this pass: ' + Object.entries(SOURCES).filter(([, s]) => 'recheck' in s).map(([k]) => `\`${k}\``).join(', ') + '.')
  L.push('')

  // What is counted is what is drawn
  L.push('## Every region is drawn')
  L.push('')
  L.push('The lists above count a region through its v2 muscle. Since phase 5 every region of the atlas also has')
  L.push('its own sheet on the 3D figure (`muscles.ts`; deep regions as a dashed outline), so the regions the work')
  L.push('map colours and the regions the volume counts are the same ones; none falls back to its whole v2 group.')
  L.push('')
  const sheetOf = (id: string) => MUSCLE_DEFS.find((d) => d.regions.some((r) => r.id === id))
  const drawn = REGIONS.filter((r) => sheetOf(r.id)).length
  L.push(`${drawn} of ${REGIONS.length} atlas regions drawn, on ${MUSCLE_DEFS.length} sheets.`)
  L.push('')
  L.push('| v2 muscle | Regions (sheet) |')
  L.push('|---|---|')
  const groups = new Map<string, string[]>()
  for (const r of REGIONS) {
    const key = r.rollUp ?? '(not counted)'
    const sheet = sheetOf(r.id)
    const cell = `${r.id} (${sheet ? `\`${sheet.id}\`${sheet.layer === 'deep' ? ', deep' : ''}` : 'not drawn'})`
    groups.set(key, [...(groups.get(key) ?? []), cell])
  }
  for (const [m, cells] of groups) L.push(`| ${m === '(not counted)' ? m : both(input.muscleName(m as MuscleId))} | ${cells.join('; ')} |`)
  L.push('')

  // Grade counts
  const count = { A: 0, B: 0, C: 0, D: 0, contested: 0 }
  for (const m of DEFAULT_WORK_MAPS) {
    count[m.evidence]++
    if (m.contested) count.contested++
  }
  L.push('## Row grades of the 44 default maps')
  L.push('')
  L.push(`A ${count.A} · B ${count.B} · C ${count.C} · D ${count.D} · of which contested ${count.contested}.`)
  L.push('V3-SPEC §8.3 counted 2 A, 26 B, 11 weak and 5 reasoning only from [reg §5]; X6 maps "weak" to B + contested')
  L.push('or C, and "reasoning only" to C.')
  L.push('')
  return L.join('\n')
}
