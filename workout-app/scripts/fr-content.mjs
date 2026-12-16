// 3.2 (D74): the French text of the library exercises. Every { he, en } in an exercise (aliases,
// setup, execution, cues, mistakes, breathing, notes, tempo, every rich cue's text, detail and
// diagram labels, the setup card) has a path, and docs/research/fr/<id>.json maps each path to its
// French: a string, or a list for a list. The name comes from src/data/namesFr.ts (D66), so
// "name" has no entry. scripts/build-exercises.mjs calls applyFrench; this file is also a CLI:
//
//   node scripts/fr-content.mjs extract <dir> [id ...]   write <dir>/<id>.json: { path: { en, he } }
//   node scripts/fr-content.mjs fix [id ...]             French typography in docs/research/fr (in place)
//   node scripts/fr-content.mjs check [id ...]           completeness, no Hebrew, numbers kept, typography
//
// Paths: object keys joined by "."; a list item with an `id` (a rich cue) is named by its id,
// any other list item by its index: "content.richCues.grip.detail", "content.setupCard.machine.0.label".
import { readFileSync, writeFileSync, existsSync, mkdirSync, readdirSync } from 'node:fs'
import { join } from 'node:path'

const isObj = (v) => !!v && typeof v === 'object' && !Array.isArray(v)
const isLocalized = (v) => isObj(v) && 'he' in v && 'en' in v

/** Every localized node of an exercise but its name: [path, node]. */
export function frPaths(ex) {
  const out = []
  const walk = (v, path) => {
    if (isLocalized(v)) return void out.push([path, v])
    if (Array.isArray(v)) return v.forEach((x, i) => walk(x, `${path}.${isObj(x) && typeof x.id === 'string' ? x.id : i}`))
    if (isObj(v)) for (const [k, x] of Object.entries(v)) walk(x, path ? `${path}.${k}` : k)
  }
  for (const [k, v] of Object.entries(ex)) if (k !== 'name') walk(v, k)
  return out
}

/**
 * Sets `fr` on every localized node of `ex` from `fr` (path → text) and the name from `name`.
 * Returns the problems; a missing entry falls back to the English so the output still types.
 */
export function applyFrench(ex, fr, name) {
  const problems = []
  ex.name.fr = name
  const paths = frPaths(ex)
  const known = new Set(paths.map(([p]) => p))
  for (const k of Object.keys(fr)) if (k !== 'id' && !known.has(k)) problems.push(`French entry "${k}" matches nothing`)
  for (const [path, node] of paths) {
    const v = fr[path]
    const list = Array.isArray(node.en)
    if (v == null) {
      problems.push(`no French for "${path}"`)
      node.fr = list ? [...node.en] : node.en
    } else if (list !== Array.isArray(v) || (list ? v.some((s) => typeof s !== 'string' || !s.trim()) : typeof v !== 'string' || !v.trim())) {
      problems.push(`French for "${path}" must be ${list ? 'a list of texts' : 'a text'}`)
      node.fr = list ? [...node.en] : node.en
    } else node.fr = list ? v.map((s) => s.trim()) : v.trim()
  }
  return problems
}

/* ── typography (fix and check) ── */

const NBSP = ' '
const NNBSP = ' '

/**
 * French spacing: a no-break space before ":" and a narrow one before ";", "!", "?" and inside
 * « »; straight double quotes become « », straight apostrophes become ’. A colon between digits
 * (14:30, 1:2) and inside a tempo code is left alone.
 */
export function frTypography(s) {
  return s
    .replace(/'/g, '’')
    .replace(/"([^"]*)"/g, `«${NNBSP}$1${NNBSP}»`)
    .replace(/«[   ]*/g, `«${NNBSP}`)
    .replace(/[   ]*»/g, `${NNBSP}»`)
    .replace(/[   ]*:(?=\s|$)/g, `${NBSP}:`)
    .replace(/[   ]*([;!?])(?=\s|$|»)/g, `${NNBSP}$1`)
}

const HEBREW = /[֐-׿]/
const numbers = (s) => (s.match(/\d+(?:[.,]\d+)?/g) ?? []).map((n) => n.replace(',', '.'))

/** Problems of one French text against its English: Hebrew letters, lost numbers, spacing. */
export function frTextProblems(fr, en) {
  const out = []
  if (HEBREW.test(fr)) out.push('has Hebrew letters')
  const have = new Set(numbers(fr))
  const lost = [...new Set(numbers(en))].filter((n) => !have.has(n))
  if (lost.length) out.push(`numbers of the English missing: ${lost.join(', ')}`)
  if (frTypography(fr) !== fr) out.push('typography: run `node scripts/fr-content.mjs fix`')
  if (/\s{2,}/.test(fr.replace(/[  ]/g, 'x'))) out.push('double space')
  return out
}

/* ── CLI ── */

const GENERATED = 'src/data/exercises.generated.ts'
const FR_DIR = 'docs/research/fr'

function generated() {
  const s = readFileSync(GENERATED, 'utf8')
  return JSON.parse(s.slice(s.indexOf('= [', s.indexOf('GENERATED_EXERCISES:')) + 2).trim())
}

const strip = (node) => ({ en: node.en, he: node.he })

if (process.argv[1]?.replace(/\\/g, '/').endsWith('scripts/fr-content.mjs')) {
  const [cmd, ...rest] = process.argv.slice(2)
  const all = generated()
  if (cmd === 'extract') {
    const [dir, ...ids] = rest
    mkdirSync(dir, { recursive: true })
    for (const ex of all.filter((e) => !ids.length || ids.includes(e.id))) {
      const entries = Object.fromEntries(frPaths(ex).map(([p, n]) => [p, strip(n)]))
      writeFileSync(join(dir, `${ex.id}.json`), JSON.stringify({ id: ex.id, name: ex.name, entries }, null, 2) + '\n')
    }
    console.log(`extracted ${ids.length || all.length} exercise(s) to ${dir}`)
  } else if (cmd === 'fix' || cmd === 'check') {
    const files = existsSync(FR_DIR) ? readdirSync(FR_DIR).filter((f) => f.endsWith('.json')) : []
    let bad = 0
    for (const ex of all.filter((e) => !rest.length || rest.includes(e.id))) {
      const file = join(FR_DIR, `${ex.id}.json`)
      if (!files.includes(`${ex.id}.json`)) {
        if (cmd === 'check') console.log(`${ex.id}: no ${file}`), bad++
        continue
      }
      const fr = JSON.parse(readFileSync(file, 'utf8'))
      if (cmd === 'fix') {
        for (const [k, v] of Object.entries(fr)) if (k !== 'id') fr[k] = Array.isArray(v) ? v.map(frTypography) : frTypography(v)
        writeFileSync(file, JSON.stringify(fr, null, 2) + '\n')
        continue
      }
      const copy = structuredClone(ex)
      const problems = applyFrench(copy, fr, ex.name.en)
      for (const [path, node] of frPaths(copy)) {
        const en = [node.en].flat()
        ;[node.fr].flat().forEach((s, i) => {
          for (const p of frTextProblems(s, en[i] ?? en.join(' '))) problems.push(`${path}${Array.isArray(node.fr) ? `[${i}]` : ''}: ${p}`)
        })
        if (Array.isArray(node.en) && path !== 'aliases' && node.fr.length !== node.en.length) problems.push(`${path}: ${node.fr.length} items, the English has ${node.en.length}`)
      }
      for (const c of copy.content.richCues ?? []) if ([...c.text.fr].length > 64) problems.push(`richCues.${c.id}.text: ${[...c.text.fr].length} characters (64 at most)`)
      if (problems.length) bad++
      for (const p of problems) console.log(`${ex.id}: ${p}`)
    }
    if (cmd === 'fix') console.log('fixed the French typography')
    else console.log(bad ? `${bad} exercise(s) with problems` : 'French content: no problems')
    process.exitCode = bad ? 1 : 0
  } else {
    console.log('usage: node scripts/fr-content.mjs extract <dir> [id ...] | fix [id ...] | check [id ...]')
    process.exitCode = 1
  }
}
