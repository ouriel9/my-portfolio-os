// Validation rules for v2 cue files (docs/research/cues/<exercise-id>.json).
// Shared by scripts/build-exercises.mjs (--check) and src/data/exercises.cues.test.ts, so the
// build and the unit test can never disagree. Format: docs/V2-CONTRACTS.md §3.
//
// The enum lists below mirror src/core/types.ts; the unit test fails if they drift.

export const RULES = {
  minCues: 6,
  maxCues: 10,
  /** A cue line fits two lines of the cue row at 360 px (scripts/cue-lines.mjs measures it in the app font, D65). */
  maxTextChars: { he: 56, en: 60, fr: 64 },
  minDetailSentences: 2,
  maxTempoPhases: 6,
  maxTempoSec: 10,
}

export const PULLEY_HEIGHTS = ['floor', 'shin', 'knee', 'hip', 'navel', 'chest', 'shoulder', 'above-shoulder', 'forehead', 'above-head', 'top']
export const POSE_VIEWS = ['front', 'side', 'back', 'top', 'three-quarter']
/** The figure's look in a pose diagram (DiagramSpec pose `mode`, V3-SPEC §8.1): clay is the default. */
export const POSE_MODES = ['clay', 'muscles', 'work']
export const ARROW_DIRS = ['up', 'down', 'forward', 'back', 'in', 'out']
export const LEVEL_AT = ['pulley', 'shoulder', 'hip']
export const ANGLE_SUBJECTS = ['bench', 'joint', 'torso', 'cable']
export const PATH_SHAPES = ['vertical', 'j-curve', 'arc', 'diagonal']
export const DIAGRAM_KINDS = ['pose', 'angle', 'path', 'pulley', 'tempo', 'compare']
/** Degrees allowed per angle subject (see DiagramSpec in src/core/types.ts). */
export const ANGLE_RANGES = { bench: [0, 90], torso: [-90, 90], joint: [0, 180], cable: [-90, 90] }

const FILE_KEYS = ['id', 'cues', 'setupCard', 'sources', 'mistakes_detail']
const CUE_KEYS = ['id', 'text', 'detail', 'diagram']
const KEBAB = /^[a-z0-9]+(?:-[a-z0-9]+)*$/
/** A left / right joint or landmark name (`lKnee`, `rGrip`): the rig's side prefix. */
const SIDED = /^[lr][A-Z]/
const HEBREW = /[֐-׿]/

// Hebrew coaching text uses the gender-neutral infinitive ("לשבת", "לתפוס"), never the masculine
// imperative or 2nd-person pronouns (DECISIONS.md D14). Same word list as src/data/exercises.content.test.ts.
const IMPERATIVES = [
  'שכב', 'תפוס', 'סגור', 'הנח', 'קרב', 'משוך', 'צור', 'הצב', 'דחוף', 'הורד', 'קח', 'נעל', 'גע', 'שמור', 'נשום',
  'נשוף', 'שאף', 'החזק', 'כוון', 'כוונן', 'שב', 'התחל', 'כווץ', 'עצור', 'כופף', 'רד', 'הרם', 'רשום', 'חזור',
  'עבוד', 'תן', 'הטה', 'הוסף', 'סיים', 'מקם', 'התכופף', 'השתמש', 'בחר', 'קבע', 'יישר', 'בדוק', 'הימנע',
  'היתלה', 'שחרר', 'היכנס', 'הכנס', 'קום', 'הישאר', 'החזר', 'הסתובב', 'סובב', 'התיישר', 'תלה', 'כרע', 'הובל',
  'הצמד', 'הוצא', 'התרומם', 'הושט', 'קפוץ', 'התקדם', 'חבק', 'השאר', 'שקול', 'ודא', 'הברג', 'לבש', 'התרחק',
]
const PRONOUNS = ['אתה', 'שלך', 'לך', 'ממך', 'אליך', 'אותך', 'עצמך', 'עליך', 'מאחוריך']
const E = '(?=$|[\\s,.:;)״"\'—–־-])'
// Pronouns anywhere; "אל ת…" anywhere (except "אל תוך" = into); imperatives only where a clause
// starts (so the adjectives in "הכיווץ החזק ביותר" / "אגודל סגור" are not flagged).
const PRONOUN = new RegExp(`(?:^|[\\s(,.:;״"\'—–־-])(ו?(?:${PRONOUNS.join('|')}))${E}`)
const NEGATIVE = new RegExp(`(?:^|[\\s(,.:;״"\'—–־-])(ו?אל ת(?!וך${E})[א-ת]+)${E}`)
const IMPERATIVE = new RegExp(`(?:^|[.:;!?—–(]\\s*|,\\s*|\\s-\\s*)(ו?(?:${IMPERATIVES.join('|')}))${E}`)

/** The first masculine / 2nd-person form in a Hebrew text, or null. */
export function masculineForm(text) {
  const t = String(text)
  const m = PRONOUN.exec(t) ?? NEGATIVE.exec(t) ?? IMPERATIVE.exec(t)
  return m ? m[1] : null
}

const isObj = (v) => !!v && typeof v === 'object' && !Array.isArray(v)
const isNum = (v) => typeof v === 'number' && Number.isFinite(v)
const chars = (s) => [...s].length

/** Sentences in a text: runs ending in . ! ? (or the end of the text) that contain a letter. */
export function countSentences(text) {
  return String(text)
    .split(/[.!?…]+["'”״)\]]*(?=\s|$)/u)
    .filter((part) => /\p{L}/u.test(part)).length
}

function unknownKeys(obj, allowed, where, out) {
  for (const k of Object.keys(obj)) if (!allowed.includes(k)) out.push(`${where}: unknown key "${k}"`)
}

/**
 * { he, en }: both non-empty; Hebrew text with letters has Hebrew ones, English text has none.
 * `fr` is optional here: the cue files are he / en and build-exercises adds the French from
 * docs/research/fr (D74); when it is there it follows the English rules.
 */
function localized(v, where, out, opts = {}) {
  if (!isObj(v)) return void out.push(`${where}: must be { he, en }`)
  unknownKeys(v, ['he', 'en', 'fr'], where, out)
  for (const lang of ['he', 'en', ...('fr' in v ? ['fr'] : [])]) {
    const s = v[lang]
    if (typeof s !== 'string' || !s.trim()) {
      out.push(`${where}.${lang}: missing`)
      continue
    }
    // A Hebrew text with letters must have Hebrew ones ("30°" alone is fine).
    if (lang === 'he' && /\p{L}/u.test(s) && !HEBREW.test(s)) out.push(`${where}.he: has letters but no Hebrew ones`)
    if (lang === 'he' && masculineForm(s)) out.push(`${where}.he: "${masculineForm(s)}" is masculine / 2nd person: use the gender-neutral infinitive (D14)`)
    if (lang !== 'he' && HEBREW.test(s)) out.push(`${where}.${lang}: contains Hebrew letters`)
    const max = typeof opts.maxChars === 'object' ? opts.maxChars[lang] : opts.maxChars
    if (max && chars(s) > max) out.push(`${where}.${lang}: ${chars(s)} chars (max ${max})`)
    if (opts.minSentences && countSentences(s) < opts.minSentences)
      out.push(`${where}.${lang}: ${countSentences(s)} sentence(s) (min ${opts.minSentences})`)
  }
}

function oneOf(v, list, where, out) {
  if (!list.includes(v)) out.push(`${where}: "${v}" is not one of ${list.join(', ')}`)
}

/**
 * Problems of one diagram (empty = valid). ctx: { poseTargets: string[], angleJoints: string[],
 * muscles: string[] }.
 */
export function validateDiagram(d, ctx, where = 'diagram', nested = false) {
  const out = []
  if (!isObj(d)) return [`${where}: must be an object`]
  if (!DIAGRAM_KINDS.includes(d.kind)) return [`${where}.kind: "${d.kind}" is not one of ${DIAGRAM_KINDS.join(', ')}`]
  const targets = new Set(ctx.poseTargets)
  const muscles = new Set(ctx.muscles)
  const highlightable = new Set([...ctx.poseTargets, ...ctx.muscles])
  switch (d.kind) {
    case 'pose': {
      unknownKeys(d, ['kind', 'phase', 'view', 'highlight', 'overlays', 'mode'], where, out)
      if (!isNum(d.phase) || d.phase < 0 || d.phase > 1) out.push(`${where}.phase: ${d.phase} is not a number in [0, 1]`)
      oneOf(d.view, POSE_VIEWS, `${where}.view`, out)
      if (d.mode !== undefined) oneOf(d.mode, POSE_MODES, `${where}.mode`, out)
      if (d.highlight !== undefined) {
        if (!Array.isArray(d.highlight)) out.push(`${where}.highlight: must be an array`)
        else for (const h of d.highlight) if (!highlightable.has(h)) out.push(`${where}.highlight: unknown joint/landmark/muscle "${h}"`)
      }
      if (d.overlays !== undefined) {
        if (!Array.isArray(d.overlays)) out.push(`${where}.overlays: must be an array`)
        else
          d.overlays.forEach((o, i) => {
            const w = `${where}.overlays[${i}]`
            if (!isObj(o)) return void out.push(`${w}: must be an object`)
            if (o.type === 'angle') {
              unknownKeys(o, ['type', 'joint'], w, out)
              oneOf(o.joint, ctx.angleJoints, `${w}.joint`, out)
            } else if (o.type === 'level') {
              unknownKeys(o, ['type', 'at'], w, out)
              oneOf(o.at, LEVEL_AT, `${w}.at`, out)
            } else if (o.type === 'arrow') {
              unknownKeys(o, ['type', 'joint', 'dir'], w, out)
              if (!targets.has(o.joint)) out.push(`${w}.joint: unknown joint/landmark "${o.joint}"`)
              // a name that is also a muscle id (`chest`) means the muscle in cue files: no anchor
              else if (muscles.has(o.joint)) out.push(`${w}.joint: "${o.joint}" is a muscle id in cue files; anchor the arrow at a landmark (the chest: "sternum")`)
              oneOf(o.dir, ARROW_DIRS, `${w}.dir`, out)
              // in / out run along the left-right axis from a left or right point; the midline has no "in"
              if ((o.dir === 'in' || o.dir === 'out') && typeof o.joint === 'string' && !SIDED.test(o.joint))
                out.push(`${w}: "${o.dir}" needs a left / right joint or landmark (l… / r…), not "${o.joint}"`)
            } else out.push(`${w}.type: "${o.type}" is not one of angle, level, arrow`)
          })
      }
      break
    }
    case 'angle': {
      unknownKeys(d, ['kind', 'from', 'to', 'label', 'subject'], where, out)
      oneOf(d.subject, ANGLE_SUBJECTS, `${where}.subject`, out)
      const [lo, hi] = ANGLE_RANGES[d.subject] ?? [-360, 360]
      for (const k of ['from', 'to']) {
        if (!isNum(d[k])) out.push(`${where}.${k}: must be a number (degrees)`)
        else if (d[k] < lo || d[k] > hi) out.push(`${where}.${k}: ${d[k]}° is outside ${lo}–${hi}° for "${d.subject}"`)
      }
      localized(d.label, `${where}.label`, out)
      break
    }
    case 'path':
      unknownKeys(d, ['kind', 'shape', 'label'], where, out)
      oneOf(d.shape, PATH_SHAPES, `${where}.shape`, out)
      localized(d.label, `${where}.label`, out)
      break
    case 'pulley':
      unknownKeys(d, ['kind', 'height', 'towers'], where, out)
      oneOf(d.height, PULLEY_HEIGHTS, `${where}.height`, out)
      if (d.towers !== 1 && d.towers !== 2) out.push(`${where}.towers: must be 1 or 2`)
      break
    case 'tempo':
      unknownKeys(d, ['kind', 'phases'], where, out)
      if (!Array.isArray(d.phases) || !d.phases.length || d.phases.length > RULES.maxTempoPhases)
        out.push(`${where}.phases: 1–${RULES.maxTempoPhases} phases`)
      else
        d.phases.forEach((p, i) => {
          const w = `${where}.phases[${i}]`
          if (!isObj(p)) return void out.push(`${w}: must be { label, sec }`)
          unknownKeys(p, ['label', 'sec'], w, out)
          localized(p.label, `${w}.label`, out)
          if (!isNum(p.sec) || p.sec < 0 || p.sec > RULES.maxTempoSec) out.push(`${w}.sec: ${p.sec} is not 0–${RULES.maxTempoSec}`)
        })
      break
    case 'compare':
      unknownKeys(d, ['kind', 'good', 'bad', 'goodLabel', 'badLabel'], where, out)
      if (nested) out.push(`${where}: a compare cannot contain another compare`)
      for (const side of ['good', 'bad']) {
        if (isObj(d[side]) && d[side].kind === 'compare') out.push(`${where}.${side}: a compare cannot contain another compare`)
        else out.push(...validateDiagram(d[side], ctx, `${where}.${side}`, true))
      }
      localized(d.goodLabel, `${where}.goodLabel`, out)
      localized(d.badLabel, `${where}.badLabel`, out)
      break
  }
  return out
}

/** Problems of a setup card (empty = valid). */
export function validateSetupCard(card, where = 'setupCard') {
  const out = []
  if (!isObj(card)) return [`${where}: must be an object`]
  unknownKeys(card, ['pulley', 'stance', 'position', 'machine'], where, out)
  if (card.pulley !== undefined) {
    const p = card.pulley
    const w = `${where}.pulley`
    if (!isObj(p)) out.push(`${w}: must be an object`)
    else {
      unknownKeys(p, ['height', 'towers', 'attachment', 'note'], w, out)
      oneOf(p.height, PULLEY_HEIGHTS, `${w}.height`, out)
      if (p.towers !== 1 && p.towers !== 2) out.push(`${w}.towers: must be 1 or 2`)
      localized(p.attachment, `${w}.attachment`, out)
      if (p.note !== undefined) localized(p.note, `${w}.note`, out)
    }
  }
  if (card.stance !== undefined) localized(card.stance, `${where}.stance`, out)
  if (card.position !== undefined) localized(card.position, `${where}.position`, out)
  if (card.machine !== undefined) {
    if (!Array.isArray(card.machine)) out.push(`${where}.machine: must be an array`)
    else
      card.machine.forEach((m, i) => {
        const w = `${where}.machine[${i}]`
        if (!isObj(m)) return void out.push(`${w}: must be { label, value }`)
        unknownKeys(m, ['label', 'value'], w, out)
        localized(m.label, `${w}.label`, out)
        localized(m.value, `${w}.value`, out)
      })
  }
  if (!card.pulley && !card.stance && !card.position && !card.machine?.length) out.push(`${where}: empty (leave it out instead)`)
  return out
}

/** Problems of one cue (empty = valid). */
export function validateCue(cue, ctx, where = 'cue') {
  const out = []
  if (!isObj(cue)) return [`${where}: must be an object`]
  unknownKeys(cue, CUE_KEYS, where, out)
  if (typeof cue.id !== 'string' || !KEBAB.test(cue.id)) out.push(`${where}.id: "${cue.id}" is not a kebab-case id`)
  localized(cue.text, `${where}.text`, out, { maxChars: RULES.maxTextChars })
  localized(cue.detail, `${where}.detail`, out, { minSentences: RULES.minDetailSentences })
  if (cue.diagram !== undefined) out.push(...validateDiagram(cue.diagram, ctx, `${where}.diagram`))
  return out
}

/**
 * Problems of a whole cue file (empty = valid).
 * ctx: { exerciseIds: string[], fileId?: string (from the file name), poseTargets, angleJoints, muscles }.
 */
export function validateCueFile(file, ctx) {
  const out = []
  const name = ctx.fileId ?? file?.id ?? '?'
  if (!isObj(file)) return [`${name}: must be a JSON object`]
  unknownKeys(file, FILE_KEYS, name, out)
  if (typeof file.id !== 'string') out.push(`${name}.id: missing`)
  else {
    if (ctx.fileId && file.id !== ctx.fileId) out.push(`${name}.id: "${file.id}" does not match the file name`)
    if (!ctx.exerciseIds.includes(file.id)) out.push(`${name}.id: "${file.id}" is not an exercise id`)
  }
  if (!Array.isArray(file.cues)) out.push(`${name}.cues: must be an array`)
  else {
    if (file.cues.length < RULES.minCues || file.cues.length > RULES.maxCues)
      out.push(`${name}.cues: ${file.cues.length} cues (need ${RULES.minCues}–${RULES.maxCues})`)
    const seen = new Set()
    file.cues.forEach((c, i) => {
      const where = `${name}.cues[${i}${c && typeof c.id === 'string' ? `:${c.id}` : ''}]`
      if (c && typeof c.id === 'string') {
        if (seen.has(c.id)) out.push(`${where}.id: duplicate id "${c.id}"`)
        seen.add(c.id)
      }
      out.push(...validateCue(c, ctx, where))
    })
  }
  if (file.setupCard !== undefined) out.push(...validateSetupCard(file.setupCard, `${name}.setupCard`))
  if (file.sources !== undefined && !(Array.isArray(file.sources) && file.sources.every((s) => typeof s === 'string')))
    out.push(`${name}.sources: must be an array of strings`)
  return out
}
