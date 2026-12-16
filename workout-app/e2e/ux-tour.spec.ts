/**
 * UX tour: a screenshot of every route in src/app/App.tsx and the key states, in Hebrew, with
 * realistic data (the owner's A/B program, five weeks of history with PRs, tennis, a run, a
 * treadmill run, a stretch session, an active workout), for a design review.
 *
 * Opt-in: UX_TOUR=<dir> writes <dir>/<project>-NN-<name>.png and <dir>/metrics.jsonl (one line per
 * shot: scroll height, sideways overflow, clipped text, small tap targets, section headings with
 * their offsets). The 360 × 780 shots of the busiest screens are written by the phone-390 run
 * (it resizes the viewport). Each step is soft: a step that fails is logged in metrics.jsonl as
 * { step, error } and the tour goes on, so one run gives as many screens as it can.
 *
 *   UX_TOUR=/tmp/tour E2E_BASE_URL=http://localhost:5392/ npx playwright test e2e/ux-tour.spec.ts --project=phone-390
 *
 * UX_TOUR_ONLY=<regex> runs only the steps whose name matches (onboarding and seeding still run, unshot):
 *   UX_TOUR_ONLY='^exercise' UX_TOUR=/tmp/tour … (the exercise page: closed, two sections open, old tab URLs)
 * UX_TOUR_SCHEME=light shoots the light theme (dark by default); UX_TOUR_WIDTH=360 shoots the whole
 * tour at 360 × 780 (the phone-390 project, resized). UX_TOUR_LANG=en|fr runs the whole tour in English
 * or French (Hebrew by default, D74): onboarding picks the language, and every name the tour looks
 * for comes from TX, the app's own strings in that language.
 */
import { appendFileSync, mkdirSync } from 'node:fs'
import { expect, test, type Page } from '@playwright/test'

const DIR = process.env.UX_TOUR
const ONLY = process.env.UX_TOUR_ONLY ? new RegExp(process.env.UX_TOUR_ONLY) : null
const SMALL = { width: 360, height: 780 }
const BASE = process.env.UX_TOUR_WIDTH === '360' ? SMALL : { width: 390, height: 844 }
const LANG = (process.env.UX_TOUR_LANG ?? 'he') as 'he' | 'en' | 'fr'

/**
 * The names the tour looks for, in English and French (the app's own strings; a pattern by its
 * source). Hebrew is the key, so the steps read as before.
 */
const TX: Record<string, { en: string; fr: string }> = {
  המשך: { en: 'Continue', fr: 'Continuer' },
  'סיום ההגדרה': { en: 'Finish setup', fr: 'Terminer la configuration' },
  'לא עכשיו': { en: 'Not now', fr: 'Plus tard' },
  'הוספת פעילות': { en: 'Add activity', fr: 'Ajouter une activité' },
  טניס: { en: 'Tennis', fr: 'Tennis' },
  ריצה: { en: 'Run', fr: 'Course à pied' },
  'פרטים נוספים': { en: 'More details', fr: 'Plus de détails' },
  'בחירת אימון אחר': { en: 'Pick another workout', fr: 'Choisir une autre séance' },
  'בחירת אימון': { en: 'Pick a workout', fr: 'Choisir une séance' },
  'ניידות|מתיח': { en: 'Mobility|Stretch', fr: 'Mobilité|Étirement' },
  ניידות: { en: 'Mobility', fr: 'Mobilité' },
  כתף: { en: 'shoulder', fr: 'épaule' },
  '^סינון': { en: '^Filters', fr: '^Filtres' },
  חזה: { en: 'Chest', fr: 'Pectoraux' },
  '^הצגת': { en: '^Show', fr: '^Afficher' },
  '^הסרת': { en: '^Remove', fr: '^Retirer' },
  'יצירת תרגיל': { en: 'Create exercise', fr: 'Créer un exercice' },
  דגשים: { en: 'Cues', fr: 'Consignes' },
  היסטוריה: { en: 'History', fr: 'Historique' },
  הדגמה: { en: 'Demo', fr: 'Démo' },
  'כיוון והתמקמות': { en: 'Setup and position', fr: 'Installation et position' },
  'הוספת תרגיל': { en: 'Add exercise', fr: 'Ajouter un exercice' },
  '^רק ב': { en: '^Only ', fr: '^Seulement le ' },
  הוספה: { en: 'Add', fr: 'Ajouter' },
  'ספירת מנוחה עולה': { en: 'Count the rest up', fr: 'Afficher le repos écoulé' },
  'הצגת אורך המנוחה': { en: 'Show the rest’s length', fr: 'Afficher la durée du repos' },
  '^שדות בשעון': { en: '^Watch fields', fr: '^Champs de la montre' },
  'שדות בשעון': { en: 'Watch fields', fr: 'Champs de la montre' },
  '^ייצוא גיבוי': { en: '^Export backup', fr: '^Exporter une sauvegarde' },
  'ייצוא גיבוי': { en: 'Export backup', fr: 'Exporter une sauvegarde' },
  '^ייבוא מטקסט': { en: '^Import from text', fr: '^Importer depuis un texte' },
  'ייבוא גיבוי מטקסט': { en: 'Import backup from text', fr: 'Importer une sauvegarde depuis un texte' },
  'מחיקת כל הנתונים': { en: 'Delete all data', fr: 'Supprimer toutes les données' },
  'נקודה עשרונית': { en: 'Decimal point', fr: 'Séparateur décimal' },
  '^התחלת אימון': { en: '^Start (?:workout )?', fr: '^Commencer ' },
  '^משקל בסט 2(?::|$)': { en: '^Set 2 weight(?::|$)', fr: '^Charge de la série 2(?::|$)' },
  '^משקל בסט 3(?::|$)': { en: '^Set 3 weight(?::|$)', fr: '^Charge de la série 3(?::|$)' },
  ', משקל$': { en: ', Weight$', fr: ', Charge$' },
  ', חזרות$': { en: ', Reps$', fr: ', Répétitions$' },
  הבא: { en: 'Next', fr: 'Suivant' },
  רישום: { en: 'Log', fr: 'Valider' },
  'טיימר מנוחה': { en: 'Rest timer', fr: 'Minuteur de repos' },
  'סגירת המקלדת': { en: 'Close keypad', fr: 'Fermer le pavé numérique' },
  'סימון סט 3 כבוצע': { en: 'Mark set 3 done', fr: 'Valider la série 3' },
  'סיום אימון': { en: 'Finish workout', fr: 'Terminer la séance' },
  '^סיום אימון': { en: '^Finish workout', fr: '^Terminer la séance' },
  'כמה קשה היה האימון?': { en: 'How hard was the session?', fr: 'Quelle a été la difficulté de la séance\u202f?' },
  'ניווט ראשי': { en: 'Main', fr: 'Navigation principale' },
  היום: { en: 'Today', fr: 'Aujourd’hui' },
  'עוד היום': { en: 'Also today', fr: 'Également aujourd’hui' },
  '^התחלת ': { en: '^Start ', fr: '^Commencer ' },
  'התחלה עכשיו': { en: 'Start now', fr: 'Démarrer' },
  סיום: { en: 'End', fr: 'Terminer' },
}
/** A name in the tour's language. */
const x = (he: string): string => (LANG === 'he' ? he : (TX[he]?.[LANG] ?? he))
/** A pattern in the tour's language (TX by its source). */
const rx = (he: RegExp): RegExp => (LANG === 'he' ? he : new RegExp(TX[he.source]?.[LANG] ?? he.source, he.flags))

test.use({
  reducedMotion: 'reduce',
  colorScheme: process.env.UX_TOUR_SCHEME === 'light' ? 'light' : 'dark',
  viewport: BASE,
  actionTimeout: 8_000,
  navigationTimeout: 15_000,
})

/* ───────────────────────── seeding ───────────────────────── */

/** Base working weight (kg) per exercise of the owner's A/B program; null = bodyweight. */
const BASE_KG: Record<string, number | null> = {
  'barbell-bench-press': 70,
  'decline-barbell-bench-press': 62.5,
  'pec-deck': 45,
  'rope-triceps-pushdown': 25,
  'overhead-cable-triceps-extension': 20,
  'cable-lateral-raise-bilateral': 7.5,
  'cable-reverse-fly': 10,
  'ab-crunch-machine': 40,
  'pull-up': null,
  'seated-cable-row': 60,
  'seated-dumbbell-curl': 14,
  'seated-hammer-curl': 16,
  'preacher-curl-machine': 30,
  'leg-press': 160,
  'leg-press-calf-raise': 120,
  'leg-extension': 55,
  'seated-leg-curl': 45,
  'hip-abduction-machine': 50,
  'hip-adduction-machine': 50,
  'back-extension-45': null,
  'side-back-extension': null,
}

type Seeded = {
  pid: string
  wids: string[]
  tennisId: string
  runId: string
  stretchItem: string
  routineId: string
}

/**
 * Writes the history straight into IndexedDB (the app's own tables, see src/core/types.ts):
 * lifting sessions on alternating A/B days over five weeks with weights rising weekly (so the
 * last sessions are PRs), a stretch session, tennis matches, a run and a treadmill run, a few
 * bodyweights, and today's weekly plan: tennis and the weekly stretch routine.
 */
async function seed(page: Page, baseKg: Record<string, number | null>): Promise<Seeded> {
  return page.evaluate(
    (BASE) =>
      new Promise<Seeded>((resolve, reject) => {
        const open = indexedDB.open('forma')
        open.onerror = () => reject(open.error)
        open.onsuccess = () => {
          const idb = open.result
          const rd = idb.transaction(['settings', 'programs', 'routines'])
          const all: {
            settings?: { activeProgramId: string }
            programs?: Array<{
              id: string
              workouts: Array<{
                id: string
                name: string
                focus?: string
                exercises: Array<{
                  id: string
                  exerciseId: string
                  sets: number
                  repMin: number
                  repMax: number
                  restSec: number
                }>
              }>
            }>
            routines?: Array<{
              id: string
              templateId?: string
              name?: string
              exercises: Array<{
                id: string
                exerciseId: string
                holdSec?: number
                pace?: string
                transitionSec?: number
                pnfCycles?: number
                repMin: number
                repMax: number
                restSec: number
              }>
              days?: number[]
            }>
          } = {}
          rd.objectStore('settings').get('app').onsuccess = (e) => (all.settings = (e.target as IDBRequest).result)
          rd.objectStore('programs').getAll().onsuccess = (e) => (all.programs = (e.target as IDBRequest).result)
          rd.objectStore('routines').getAll().onsuccess = (e) => (all.routines = (e.target as IDBRequest).result)
          rd.onerror = () => reject(rd.error)
          rd.oncomplete = () => {
            try {
              const program = all.programs!.find((p) => p.id === all.settings!.activeProgramId) ?? all.programs![0]
              const [A, B] = program.workouts
              const rid = () => Math.random().toString(36).slice(2, 12)
              const DAY = 86_400_000
              const at = (daysAgo: number, h: number, m = 0) => {
                const d = new Date(Date.now() - daysAgo * DAY)
                d.setHours(h, m, 0, 0)
                return d.getTime()
              }
              const sessions: unknown[] = []
              const sets: unknown[] = []
              // 14 lifting days, oldest first; A then B alternating; the last one (2 days ago) is A.
              const days = [33, 31, 28, 26, 24, 21, 19, 17, 14, 12, 10, 7, 5, 2]
              days.forEach((ago, i) => {
                const w = i % 2 === 0 ? A : B
                const week = Math.floor((33 - ago) / 7)
                const sid = rid()
                const t0 = at(ago, 18, 5)
                let t = t0
                const exercises = w.exercises.map((slot) => ({
                  id: rid(),
                  exerciseId: slot.exerciseId,
                  slotId: slot.id,
                  repMin: slot.repMin,
                  repMax: slot.repMax,
                  restSec: slot.restSec,
                }))
                exercises.forEach((se, k) => {
                  const slot = w.exercises[k]
                  const base = BASE[se.exerciseId]
                  const step = base == null ? 0 : base >= 100 ? 5 : base >= 40 ? 2.5 : 1
                  for (let n = 0; n < slot.sets; n++) {
                    t += 60_000 + slot.restSec * 1000
                    const reps = Math.max(slot.repMin, slot.repMax - 1 - n - (week % 2))
                    sets.push({
                      id: rid(),
                      sessionId: sid,
                      sessionExerciseId: se.id,
                      exerciseId: se.exerciseId,
                      index: n,
                      kind: 'normal',
                      weightKg: base == null ? null : base + step * week,
                      reps: base == null ? Math.max(5, 10 - Math.floor(n / 2)) + (week > 2 ? 1 : 0) : reps,
                      done: true,
                      completedAt: t,
                      createdAt: t - 40_000,
                      startedAt: t - 40_000,
                    })
                  }
                })
                sessions.push({
                  id: sid,
                  programId: program.id,
                  workoutId: w.id,
                  title: w.name,
                  focus: w.focus,
                  startedAt: t0,
                  endedAt: t + 120_000,
                  exercises,
                  effort: 6 + (i % 4),
                  bodyweightKg: 82,
                })
              })
              // A stretch session (the mobility routine), 6 days ago.
              const routine = all.routines!.find((r) => r.templateId === 't3-mobility') ?? all.routines![0]
              const weekly = all.routines!.find((r) => r.templateId === 't4-full-40') ?? routine
              {
                const sid = rid()
                const t0 = at(6, 21, 0)
                let t = t0
                const exercises = routine.exercises.map((slot) => ({
                  id: rid(),
                  exerciseId: slot.exerciseId,
                  slotId: slot.id,
                  repMin: slot.repMin,
                  repMax: slot.repMax,
                  restSec: slot.restSec,
                  pace: slot.pace,
                  holdSec: slot.holdSec,
                  transitionSec: slot.transitionSec,
                  pnfCycles: slot.pnfCycles,
                }))
                exercises.forEach((se) => {
                  for (const side of ['right', 'left'] as const) {
                    const sec = se.holdSec ?? 30
                    t += (sec + 10) * 1000
                    sets.push({
                      id: rid(),
                      sessionId: sid,
                      sessionExerciseId: se.id,
                      exerciseId: se.exerciseId,
                      index: side === 'right' ? 0 : 1,
                      kind: 'normal',
                      weightKg: null,
                      reps: null,
                      durationSec: sec,
                      done: true,
                      completedAt: t,
                      createdAt: t - sec * 1000,
                      startedAt: t - sec * 1000,
                      side,
                    })
                  }
                })
                sessions.push({
                  id: sid,
                  // A bundled routine has no stored name; the app titles the session with the template's.
                  title: routine.name ?? ({ en: 'Mobility', fr: 'Mobilité' } as Record<string, string>)[document.documentElement.lang] ?? 'ניידות',
                  kind: 'stretch',
                  routineId: routine.id,
                  templateId: routine.templateId,
                  startedAt: t0,
                  endedAt: t + 30_000,
                  exercises,
                })
              }
              // Activities: three tennis matches, a run, a treadmill run.
              const now = Date.now()
              const act = (id: string, daysAgo: number, h: number, durationSec: number, extra: Record<string, unknown>) => {
                const s = at(daysAgo, h)
                return {
                  id,
                  startedAt: s,
                  endedAt: s + durationSec * 1000,
                  durationSec,
                  source: 'manual',
                  createdAt: now,
                  updatedAt: now,
                  ...extra,
                }
              }
              const fmt = {
                sets: 3,
                ad: true,
                tb: true,
                mtb: true,
                first: 'me',
                doubles: false,
              }
              const tennisId = 'tour-tennis-1'
              const runId = 'tour-run-1'
              const activities = [
                act(tennisId, 1, 19, 5400, {
                  type: 'tennis',
                  variant: 'singles',
                  mode: 'match',
                  tennis: {
                    result: 'won',
                    score: '6-4 3-6 10-8',
                    sets: [
                      [6, 4, 0, 0, 0],
                      [3, 6, 0, 0, 0],
                      [1, 0, 10, 8, 2],
                    ],
                    format: fmt,
                    points: [78, 65],
                  },
                  hrAvg: 141,
                  hrMax: 178,
                  kcal: 640,
                  effort: 8,
                }),
                act('tour-tennis-2', 8, 19, 4800, {
                  type: 'tennis',
                  variant: 'singles',
                  mode: 'match',
                  tennis: {
                    result: 'lost',
                    score: '4-6 6-7(5)',
                    sets: [
                      [4, 6, 0, 0, 0],
                      [6, 7, 5, 7, 1],
                    ],
                    format: fmt,
                  },
                  hrAvg: 138,
                  kcal: 560,
                }),
                act('tour-tennis-3', 15, 19, 3600, {
                  type: 'tennis',
                  variant: 'doubles',
                  mode: 'practice',
                  intensity: 'moderate',
                  kcal: 380,
                }),
                act(runId, 4, 7, 1560, {
                  type: 'run',
                  distanceM: 5200,
                  hrAvg: 156,
                  hrMax: 172,
                  kcal: 410,
                  effort: 6,
                }),
                act('tour-treadmill-1', 11, 7, 1800, {
                  type: 'treadmill',
                  distanceM: 5000,
                  segments: [
                    { durationSec: 600, speedKmh: 9, inclinePct: 1 },
                    { durationSec: 1200, speedKmh: 10.5, inclinePct: 1 },
                  ],
                  kcal: 390,
                }),
              ]
              const bodyweights = [33, 19, 5].map((ago, i) => ({
                id: rid(),
                day: new Date(at(ago, 8)).toLocaleDateString('sv-SE'),
                kg: 83 - i * 0.6,
                createdAt: now,
              }))
              const wr = idb.transaction(['sessions', 'sets', 'activities', 'bodyweights', 'weekPlan'], 'readwrite')
              for (const s of sessions) wr.objectStore('sessions').put(s)
              for (const s of sets) wr.objectStore('sets').put(s)
              for (const a of activities) wr.objectStore('activities').put(a)
              for (const b of bodyweights) wr.objectStore('bodyweights').put(b)
              // Tennis and the weekly stretch are planned for today, so Today lists them.
              wr.objectStore('weekPlan').put({
                weekday: new Date().getDay(),
                items: [
                  { id: rid(), kind: 'activity', type: 'tennis' },
                  { id: rid(), kind: 'routine', routineId: weekly.id },
                ],
                updatedAt: now,
              })
              wr.onerror = () => reject(wr.error)
              wr.oncomplete = () => {
                idb.close()
                resolve({
                  pid: program.id,
                  wids: program.workouts.map((x) => x.id),
                  tennisId,
                  runId,
                  stretchItem: routine.exercises[0].exerciseId,
                  routineId: weekly.id,
                })
              }
            } catch (e) {
              reject(e)
            }
          }
        }
      }),
    baseKg,
  )
}

/* ───────────────────────── shots and metrics ───────────────────────── */

/** What a reviewer cannot see on a picture: overflow, clipped text, small targets, the section list. */
function audit(page: Page) {
  return page.evaluate(() => {
    const vis = (el: Element) => {
      const r = el.getBoundingClientRect()
      const s = getComputedStyle(el)
      return r.width > 0 && r.height > 0 && s.visibility !== 'hidden' && s.display !== 'none'
    }
    const txt = (el: Element) => ((el as HTMLElement).innerText || el.getAttribute('aria-label') || '').replace(/\s+/g, ' ').trim().slice(0, 50)
    const scroller = (() => {
      const se = document.scrollingElement as HTMLElement
      if (se.scrollHeight > se.clientHeight + 2) return se
      let best: HTMLElement | null = null
      for (const el of document.querySelectorAll<HTMLElement>('*')) {
        const oy = getComputedStyle(el).overflowY
        if ((oy === 'auto' || oy === 'scroll') && el.scrollHeight > el.clientHeight + 2 && (!best || el.scrollHeight > best.scrollHeight)) best = el
      }
      return best ?? se
    })()
    const clipped: string[] = []
    for (const el of document.querySelectorAll<HTMLElement>('body *')) {
      if (!vis(el) || !el.childNodes.length || ![...el.childNodes].some((n) => n.nodeType === 3 && n.textContent!.trim())) continue
      const s = getComputedStyle(el)
      const hiddenX = s.overflowX !== 'visible' || s.textOverflow === 'ellipsis'
      const hiddenY = s.overflowY !== 'visible' || Number(s.webkitLineClamp) > 0
      if ((hiddenX && el.scrollWidth > el.clientWidth + 1) || (hiddenY && el.scrollHeight > el.clientHeight + 2)) clipped.push(txt(el))
    }
    const small: string[] = []
    for (const el of document.querySelectorAll(
      'button, a[href], [role="button"], [role="tab"], [role="radio"], [role="checkbox"], [role="switch"], input, select',
    )) {
      if (!vis(el)) continue
      const r = el.getBoundingClientRect()
      if (r.bottom < 0 || r.top > innerHeight) continue
      // The tap area, not the drawing: a positioned ::before / ::after (hit slop, `hit-44`) counts.
      let w = r.width
      let h = r.height
      for (const p of ['::before', '::after']) {
        const ps = getComputedStyle(el, p)
        if (ps.content === 'none' || ps.content === 'normal' || ps.position !== 'absolute' || ps.pointerEvents === 'none') continue
        w = Math.max(w, parseFloat(ps.width) || 0)
        h = Math.max(h, parseFloat(ps.height) || 0)
      }
      if (w < 40 || h < 40) small.push(`${txt(el) || el.tagName} ${Math.round(w)}x${Math.round(h)}`)
    }
    const top = scroller === document.scrollingElement ? 0 : scroller.getBoundingClientRect().top
    const headings = [...document.querySelectorAll('h1, h2, h3, [role="heading"]')]
      .filter(vis)
      .map((h) => `${Math.round(h.getBoundingClientRect().top - top + scroller.scrollTop)}:${txt(h)}`)
    return {
      scrollH: scroller.scrollHeight,
      viewH: scroller.clientHeight,
      sideways: document.documentElement.scrollWidth - document.documentElement.clientWidth,
      clipped: [...new Set(clipped)].slice(0, 12),
      small: [...new Set(small)].slice(0, 12),
      headings: headings.slice(0, 40),
    }
  })
}

async function scrollToBottom(page: Page) {
  await page.evaluate(() => {
    const se = document.scrollingElement as HTMLElement
    se.scrollTop = se.scrollHeight
    for (const el of document.querySelectorAll<HTMLElement>('*')) {
      const oy = getComputedStyle(el).overflowY
      if ((oy === 'auto' || oy === 'scroll') && el.scrollHeight > el.clientHeight + 2) el.scrollTop = el.scrollHeight
    }
  })
  await page.waitForTimeout(400)
}

function tour(page: Page, project: string) {
  let n = 0
  // With UX_TOUR_ONLY, shots are taken inside the matching steps only.
  let inStep = !ONLY
  const log = (o: unknown) => appendFileSync(`${DIR}/metrics.jsonl`, JSON.stringify(o) + '\n')
  const shot = async (name: string, opts: { bottom?: boolean } = {}) => {
    if (!inStep) return
    await page.addStyleTag({
      content: '[data-sonner-toaster]{display:none!important}',
    })
    await page.waitForTimeout(500)
    const id = `${project}-${String(++n).padStart(2, '0')}-${name}`
    await page.screenshot({ path: `${DIR}/${id}.png` })
    log({ id, url: page.url().replace(/^.*#/, '#'), ...(await audit(page)) })
    if (opts.bottom) {
      const before = await page.evaluate(
        () =>
          (document.scrollingElement as HTMLElement).scrollHeight > innerHeight + 4 ||
          [...document.querySelectorAll<HTMLElement>('*')].some(
            (el) => /auto|scroll/.test(getComputedStyle(el).overflowY) && el.scrollHeight > el.clientHeight + 4,
          ),
      )
      if (before) {
        await scrollToBottom(page)
        const bid = `${project}-${String(++n).padStart(2, '0')}-${name}-bottom`
        await page.screenshot({ path: `${DIR}/${bid}.png` })
        log({ id: bid })
      }
    }
  }
  /** One soft step: a failure is logged and the tour goes on. */
  const step = async (name: string, fn: () => Promise<void>) => {
    if (ONLY && !ONLY.test(name)) return
    inStep = true
    try {
      await fn()
    } catch (e) {
      log({ step: name, error: String(e).split('\n').slice(0, 3).join(' | ') })
    } finally {
      inStep = !ONLY
    }
  }
  const go = async (hash: string) => {
    await page.goto(`./#${hash}`)
    await expect(page.getByRole('main').first()).toBeVisible()
    // The same hash keeps the scroll position: start each screen at its top.
    await page.evaluate(() => window.scrollTo(0, 0))
    await page.waitForTimeout(300)
  }
  const small = async (name: string, fn: () => Promise<void>) => {
    await page.setViewportSize(SMALL)
    try {
      await fn()
      await shot(`360-${name}`)
    } finally {
      await page.setViewportSize(BASE)
    }
  }
  return { shot, step, go, small, log }
}

/* ───────────────────────── the tour ───────────────────────── */

test.describe('UX tour', () => {
  test.skip(!DIR, 'UX_TOUR=<dir> writes the tour screenshots')

  test(`every route and the key states, in ${LANG}`, async ({ page }, info) => {
    test.setTimeout(900_000)
    mkdirSync(DIR!, { recursive: true })
    const { shot, step, go, small, log } = tour(page, info.project.name)
    const dialog = (name: string | RegExp) => page.getByRole('dialog', { name })

    /* Onboarding: each step, then finish with the defaults (the owner's A/B program). */
    await page.goto('./#/')
    await expect(page).toHaveURL(/#\/onboarding$/)
    // A fresh install opens in Hebrew; the first step picks the tour's language.
    if (LANG !== 'he') await page.getByRole('radio', { name: LANG === 'en' ? 'English' : 'Français' }).click()
    const stepOf = (i: number) => (LANG === 'he' ? `שלב ${i} מתוך 4` : LANG === 'en' ? `Step ${i} of 4` : `Étape ${i} sur 4`)
    for (let i = 1; i <= 3; i++) {
      await expect(page.getByRole('progressbar', { name: stepOf(i) })).toBeVisible()
      await shot(`onboarding-${i}`, { bottom: i === 3 })
      await page.getByRole('button', { name: x('המשך'), exact: true }).click()
    }
    await expect(page.getByRole('progressbar', { name: stepOf(4) })).toBeVisible()
    await shot('onboarding-4')
    await page
      .getByRole('button', { name: x('סיום ההגדרה'), exact: true })
      .or(page.getByRole('button', { name: x('לא עכשיו'), exact: true }))
      .first()
      .click()
    await expect(page).toHaveURL(/#\/$/)
    await shot('train-empty')
    // The bundled stretch routines are added when a stretching screen first mounts.
    await page.goto('./#/stretching')
    await expect(page.locator('a[href*="#/stretching/routine-"]').first()).toBeVisible()

    const s = await seed(page, BASE_KG)
    log({ seeded: s })
    await page.reload()
    await expect(page.getByRole('main').first()).toBeVisible()

    /* Train. */
    await step('train', async () => {
      await go('/')
      await shot('train', { bottom: true })
      await small('train', () => go('/'))
    })
    await step('add activity sheet', async () => {
      await go('/')
      await page.getByRole('button', { name: x('הוספת פעילות'), exact: true }).click()
      await expect(dialog(x('הוספת פעילות'))).toBeVisible()
      await shot('add-activity-sheet')
      await small('add-activity-sheet', async () => {
        await go('/')
        await page.getByRole('button', { name: x('הוספת פעילות'), exact: true }).click()
        await expect(dialog(x('הוספת פעילות'))).toBeVisible()
      })
      await go('/')
      await page.getByRole('button', { name: x('הוספת פעילות'), exact: true }).click()
      await dialog(x('הוספת פעילות')).getByRole('button', { name: x('טניס'), exact: true }).click()
      await expect(page).toHaveURL(/#\/activity\/new\/tennis/)
      await shot('activity-form-tennis-new', { bottom: true })
      await page.getByRole('button', { name: x('פרטים נוספים'), exact: true }).click()
      await shot('activity-form-tennis-more-details')
      // "Repeat last": the form filled with the last entry's choices and duration.
      await go('/')
      await page.getByRole('button', { name: x('הוספת פעילות'), exact: true }).click()
      await dialog(x('הוספת פעילות')).locator('[data-repeat-last]').click()
      await expect(page).toHaveURL(/#\/activity\/new\//)
      await shot('activity-form-repeat-last')
    })
    await step('pick another workout', async () => {
      await go('/')
      await page.getByRole('button', { name: x('בחירת אימון אחר') }).click()
      await expect(dialog(x('בחירת אימון'))).toBeVisible()
      await shot('pick-workout-sheet')
    })

    /* History. */
    await step('history', async () => {
      await go('/history')
      await shot('history', { bottom: true })
      await small('history', () => go('/history'))
      await go('/history')
      await page.locator('[data-calendar-view] button[aria-expanded="false"]').click()
      await shot('history-month')
      await page.locator('[data-calendar-view] button[aria-expanded="true"]').click()
    })
    await step('session detail', async () => {
      await go('/history')
      const href = await page.getByRole('main').locator('a[href^="#/history/"]:not([href*="/activity/"])').first().getAttribute('href')
      await go(href!.slice(1))
      await shot('session-detail', { bottom: true })
      await small('session-detail', () => go(href!.slice(1)))
      await go(href!.slice(1))
      await page.getByRole('main').locator('[data-collapsible] button[aria-expanded]').first().click()
      await shot('session-detail-card-open')
    })
    await step('stretch session detail', async () => {
      await go('/history')
      const row = page
        .getByRole('main')
        .locator('a[href^="#/history/"]:not([href*="/activity/"])')
        .filter({ hasText: rx(/ניידות|מתיח/) })
        .first()
      await go((await row.getAttribute('href'))!.slice(1))
      await shot('session-detail-stretch', { bottom: true })
    })
    await step('activity detail', async () => {
      await go(`/history/activity/${s.tennisId}`)
      await shot('activity-detail-tennis', { bottom: true })
      await go(`/history/activity/${s.runId}`)
      await shot('activity-detail-run')
      await go(`/activity/edit/${s.tennisId}`)
      await shot('activity-form-tennis-edit', { bottom: true })
    })

    /* Progress. */
    await step('progress', async () => {
      await go('/progress')
      await shot('progress', { bottom: true })
      await small('progress', () => go('/progress'))
      await go('/progress/activity/racket')
      await shot('activity-progress-racket', { bottom: true })
      await go('/progress/activity/running')
      await shot('activity-progress-running')
    })

    /* Exercises. */
    await step('library', async () => {
      await go('/exercises')
      await shot('library', { bottom: true })
      await small('library', () => go('/exercises'))
    })
    // A search lists the exercises, then the stretch items that match; the filter sheet; no results.
    await step('library search', async () => {
      await go('/exercises')
      await page.getByRole('searchbox').fill(x('כתף'))
      await page.waitForTimeout(400)
      await shot('library-search', { bottom: true })
      await page.getByRole('searchbox').fill('')
      await page.getByRole('button', { name: rx(/^סינון/) }).click()
      await expect(page.getByRole('dialog')).toBeVisible()
      await shot('library-filter-sheet')
      await page.getByRole('dialog').getByRole('button', { name: x('חזה'), exact: true }).click()
      await page.waitForTimeout(300)
      await shot('library-filter-sheet-chest')
      await page.getByRole('dialog').getByRole('button', { name: rx(/^הצגת/) }).click()
      await page.waitForTimeout(400)
      await shot('library-filtered')
      await page.getByRole('button', { name: rx(/^הסרת/) }).first().click()
      await page.getByRole('searchbox').fill('zzqx')
      await page.waitForTimeout(400)
      await shot('library-no-results')
      await page.getByRole('searchbox').fill('')
      await page.getByRole('button', { name: x('יצירת תרגיל'), exact: true }).first().click()
      await expect(page.getByRole('dialog')).toBeVisible()
      await shot('custom-exercise-sheet', { bottom: true })
    })
    // The stretch catalog: Library › מתיחות וניידות › כל המתיחות.
    await step('stretch catalog', async () => {
      await go('/stretching/all')
      await shot('stretch-catalog', { bottom: true })
      await small('stretch-catalog', () => go('/stretching/all'))
      await page.getByRole('button', { name: rx(/^סינון/) }).click()
      await expect(page.getByRole('dialog')).toBeVisible()
      await shot('stretch-catalog-filter')
    })
    // The exercise page: every section closed (the summary card on top), then two sections open.
    const bench = '/exercises/barbell-bench-press'
    const header = (name: string) => page.getByRole('button', { name, exact: true })
    // The same hash keeps the page mounted (and its open sections): leave it first, so it starts closed.
    const fresh = async (hash: string) => {
      await go('/exercises')
      await go(hash)
    }
    await step('exercise, closed', async () => {
      await fresh(bench)
      await shot('exercise-bench', { bottom: true })
      await small('exercise-bench', () => fresh(bench))
    })
    const twoOpen = async () => {
      await fresh(bench)
      await header(x('דגשים')).click()
      await header(x('היסטוריה')).click()
      await page.waitForTimeout(500)
    }
    await step('exercise, two sections open', async () => {
      await twoOpen()
      await shot('exercise-bench-open2')
      await page.evaluate(() => window.scrollTo(0, innerHeight * 0.85))
      await shot('exercise-bench-open2-scroll')
      await small('exercise-bench-open2', twoOpen)
    })
    await step('exercise, demo open', async () => {
      const demo = async () => {
        await fresh(bench)
        await header(x('הדגמה')).click()
        await page.waitForTimeout(2500) // the 3D viewer
      }
      await demo()
      await shot('exercise-bench-demo')
      await small('exercise-bench-demo', demo)
    })
    // The old tab URLs open their one section, scrolled into view (no go(): it scrolls to the top).
    for (const tab of ['progress', 'history', 'records'])
      await step(`exercise /${tab}`, async () => {
        await page.goto(`./#${bench}/${tab}`)
        await expect(page.getByRole('main').first()).toBeVisible()
        await page.waitForTimeout(1200)
        await shot(`exercise-bench-${tab}`)
      })
    await step('exercise, cable', async () => {
      await fresh('/exercises/cable-lateral-raise-bilateral')
      await shot('exercise-cable')
      await header(x('כיוון והתמקמות')).click()
      await page.waitForTimeout(400)
      await shot('exercise-cable-setup')
    })
    await step('exercise, never logged', async () => {
      await go('/exercises/face-pull')
      await shot('exercise-never-logged')
      await small('exercise-never-logged', () => go('/exercises/face-pull'))
    })
    await step('stretch item', async () => {
      await go(`/exercises/stretch/${encodeURIComponent(s.stretchItem)}`)
      await page.waitForTimeout(800)
      await shot('stretch-item', { bottom: true })
    })

    /* Programs. */
    await step('programs', async () => {
      await go('/programs')
      await shot('programs', { bottom: true })
      await go(`/programs/${s.pid}`)
      await shot('program-editor', { bottom: true })
      await go(`/programs/${s.pid}/${s.wids[0]}`)
      await shot('workout-editor', { bottom: true })
      await small('program-editor', () => go(`/programs/${s.pid}`))
      await small('workout-editor', () => go(`/programs/${s.pid}/${s.wids[0]}`))
      await go(`/programs/${s.pid}/${s.wids[0]}`)
      await page.getByRole('button', { name: x('הוספת תרגיל'), exact: true }).click()
      await expect(page.getByRole('dialog')).toBeVisible()
      await page.waitForTimeout(500)
      await shot('exercise-picker-sheet')
    })

    /* The weekly plan (3.2). */
    await step('schedule', async () => {
      await go('/schedule')
      await shot('schedule', { bottom: true })
      await small('schedule', () => go('/schedule'))
      await go('/schedule')
      await page.getByTestId('week-plan').locator('li[aria-current="date"] button').click()
      await page.waitForTimeout(500)
      await shot('schedule-day-sheet')
      await page.getByRole('dialog').getByRole('button', { name: rx(/^רק ב/) }).click()
      await page.waitForTimeout(300)
      await shot('schedule-day-sheet-date')
      await page.getByRole('dialog').getByRole('button', { name: x('הוספה'), exact: true }).click()
      await page.waitForTimeout(400)
      await shot('schedule-add-picker', { bottom: true })
      // An empty day in the rotation: not a rest day.
      await go('/schedule')
      await page.getByTestId('week-plan').locator('li').last().locator('button').click()
      await page.waitForTimeout(500)
      await shot('schedule-day-sheet-empty')
    })
    /* The weekly plan in fixed-days mode (A today and in three days, B tomorrow): the same days as Today's strip. */
    await step('schedule fixed', async () => {
      await page.evaluate(
        ([pid, wids]) =>
          new Promise<void>((resolve, reject) => {
            const open = indexedDB.open('forma')
            open.onerror = () => reject(open.error)
            open.onsuccess = () => {
              const idb = open.result
              const tx = idb.transaction(['programs'], 'readwrite')
              const store = tx.objectStore('programs')
              store.get(pid).onsuccess = (e) => {
                const p = (e.target as IDBRequest).result
                const today = new Date().getDay()
                const days = Array.from({ length: 7 }, (_, d) => ((d - today + 7) % 7 === 0 ? wids[0] : (d - today + 7) % 7 === 1 ? wids[1] : (d - today + 7) % 7 === 3 ? wids[0] : null))
                store.put({ ...p, schedule: { mode: 'weekdays', days } })
              }
              tx.oncomplete = () => {
                idb.close()
                resolve()
              }
              tx.onerror = () => reject(tx.error)
            }
          }),
        [s.pid, s.wids] as const,
      )
      await page.reload()
      await go('/schedule')
      await shot('schedule-fixed', { bottom: true })
      await small('schedule-fixed', () => go('/schedule'))
      await go('/')
      await shot('schedule-fixed-today')
      await go('/schedule')
      await page.getByTestId('week-plan').locator('li[aria-current="date"] button').click()
      await page.waitForTimeout(500)
      await shot('schedule-fixed-day-sheet')
      await page.getByRole('dialog').getByRole('button', { name: x('הוספה'), exact: true }).click()
      await page.waitForTimeout(400)
      await shot('schedule-fixed-add-picker', { bottom: true })
      // Back to the rotation for the steps after this one.
      await page.evaluate(
        (pid) =>
          new Promise<void>((resolve, reject) => {
            const open = indexedDB.open('forma')
            open.onerror = () => reject(open.error)
            open.onsuccess = () => {
              const idb = open.result
              const tx = idb.transaction(['programs'], 'readwrite')
              const store = tx.objectStore('programs')
              store.get(pid).onsuccess = (e) => store.put({ ...(e.target as IDBRequest).result, schedule: { mode: 'rotation' } })
              tx.oncomplete = () => {
                idb.close()
                resolve()
              }
              tx.onerror = () => reject(tx.error)
            }
          }),
        s.pid,
      )
      await page.reload()
    })

    /* Today on fixed days (3.2): a workout day with the rest of today, then a rest day that leads with tennis. */
    await step('today fixed', async () => {
      const setDays = (mode: 'weekdays' | 'rotation', todayWorkout: boolean) =>
        page.evaluate(
          ([pid, wids, mode, todayWorkout]) =>
            new Promise<void>((resolve, reject) => {
              const open = indexedDB.open('forma')
              open.onerror = () => reject(open.error)
              open.onsuccess = () => {
                const idb = open.result
                const tx = idb.transaction(['programs'], 'readwrite')
                const store = tx.objectStore('programs')
                store.get(pid).onsuccess = (e) => {
                  const p = (e.target as IDBRequest).result
                  const today = new Date().getDay()
                  // A on today and two days on, B the day after; today a rest day when asked.
                  const days = Array.from({ length: 7 }, (_, d) => ((d - today + 7) % 7 === 0 ? (todayWorkout ? wids[0] : null) : (d - today + 7) % 7 === 1 ? wids[1] : (d - today + 7) % 7 === 3 ? wids[0] : null))
                  store.put({ ...p, schedule: mode === 'weekdays' ? { mode, days } : { mode } })
                }
                tx.oncomplete = () => {
                  idb.close()
                  resolve()
                }
                tx.onerror = () => reject(tx.error)
              }
            }),
          [s.pid, s.wids, mode, todayWorkout] as const,
        )
      await setDays('weekdays', true)
      await page.reload()
      await go('/')
      await shot('today-fixed', { bottom: true })
      await small('today-fixed', () => go('/'))
      await setDays('weekdays', false)
      await page.reload()
      await go('/')
      await shot('today-planned-lead', { bottom: true })
      await small('today-planned-lead', () => go('/'))
      await setDays('rotation', false)
      await page.reload()
    })

    /* Settings (3.2.0, D59): the home, each group's page, the sheets that matter, imports. */
    await step('settings', async () => {
      await go('/settings')
      await shot('settings', { bottom: true })
      await small('settings', () => go('/settings'))
      for (const g of ['general', 'profile', 'workout', 'timer', 'plates', 'stretching', 'watch', 'data', 'about']) {
        await go(`/settings/${g}`)
        await shot(`settings-${g}`, { bottom: true })
      }
      await small('settings-timer', () => go('/settings/timer'))
      await small('settings-watch', () => go('/settings/watch'))
      // §9: both rest-display switches on (the preview on the group's title reads "0:38 / 2:00"), then off again.
      await go('/settings/timer')
      const flip = async () => {
        await page.getByRole('switch', { name: rx(/ספירת מנוחה עולה/) }).click({ force: true })
        await page.getByRole('switch', { name: rx(/הצגת אורך המנוחה/) }).click({ force: true })
      }
      await flip()
      await page.getByTestId('rest-count-preview').scrollIntoViewIfNeeded()
      await shot('settings-timer-display-on')
      await flip()
      // §15: the watch fields sheet with its preview.
      await go('/settings/watch')
      await page.getByRole('button', { name: rx(/^שדות בשעון/) }).click()
      await expect(dialog(x('שדות בשעון'))).toBeVisible()
      await shot('settings-watch-fields', { bottom: true })
      await small('settings-watch-fields', async () => {
        await go('/settings/watch')
        await page.getByRole('button', { name: rx(/^שדות בשעון/) }).click()
        await expect(dialog(x('שדות בשעון'))).toBeVisible()
      })
      // Backup: export, import from text, delete everything.
      await go('/settings/data')
      await page.getByRole('button', { name: rx(/^ייצוא גיבוי/) }).click()
      await expect(dialog(x('ייצוא גיבוי'))).toBeVisible()
      await shot('settings-export-sheet')
      await go('/settings/data')
      await page.getByRole('button', { name: rx(/^ייבוא מטקסט/) }).click()
      await expect(dialog(x('ייבוא גיבוי מטקסט'))).toBeVisible()
      await shot('settings-import-text-sheet')
      await go('/settings/data')
      await page.getByRole('button', { name: x('מחיקת כל הנתונים'), exact: true }).click()
      await shot('settings-delete-confirm')
      await page.keyboard.press('Escape')
      await go('/settings/imports')
      await shot('imports', { bottom: true })
    })

    /* Stretching. */
    await step('stretching', async () => {
      await go('/stretching')
      await shot('stretching', { bottom: true })
      await go(`/stretching/${s.routineId}`)
      await shot('routine', { bottom: true })
      await go(`/stretching/${s.routineId}/edit`)
      await shot('routine-edit', { bottom: true })
      await go(`/stretching/${s.routineId}/edit`)
      await page.getByTestId('stretch-slots').locator('li').first().locator('button[aria-expanded]').click()
      await shot('routine-edit-item-open')
      await small('stretching', () => go('/stretching'))
      await small('routine', () => go(`/stretching/${s.routineId}`))
      await small('routine-edit', () => go(`/stretching/${s.routineId}/edit`))
    })

    /* Tools. */
    await step('tools', async () => {
      await go('/tools')
      await shot('tools')
      for (const t of ['plates', 'e1rm', 'warmup']) {
        await go(`/tools/${t}`)
        await shot(`tool-${t}`, { bottom: true })
      }
      // With a weight typed: the plates on the bar.
      await go('/tools/plates')
      for (const ch of '102.5') await page.getByRole('button', { name: ch === '.' ? x('נקודה עשרונית') : ch, exact: true }).first().click()
      await page.waitForTimeout(400)
      await shot('tool-plates-typed')
      await small('tool-plates', async () => {})
    })

    /* The workout: Start from Train (the default start mode: focus). */
    await step('focus', async () => {
      await go('/')
      await page
        .getByRole('button', { name: rx(/^התחלת אימון/) })
        .first()
        .click()
      await expect(page).toHaveURL(/#\/(focus|workout)$/)
      const root = page.locator('[data-focus-state]')
      const primary = page.locator('[data-focus-primary]')
      await expect(root).toHaveAttribute('data-focus-state', 'go')
      await page.waitForTimeout(800)
      await shot('focus-go')
      await small('focus-go', async () => {})
      await primary.click()
      await expect(root).toHaveAttribute('data-started', 'true')
      await shot('focus-in-set')
      await page.waitForTimeout(3300) // the set guard
      await primary.click()
      await expect(root).not.toHaveAttribute('data-started', /.*/)
      await page.waitForTimeout(600)
      await shot('focus-rest')
      await go('/focus/details')
      await shot('focus-details', { bottom: true })
    })
    await step('classic workout', async () => {
      await go('/workout')
      await shot('workout', { bottom: false })
      await small('workout', () => go('/workout'))
      const weight2 = page.getByRole('button', { name: rx(/^משקל בסט 2(?::|$)/) }).first()
      await weight2.scrollIntoViewIfNeeded()
      await weight2.click()
      const wpad = page.getByRole('region', { name: rx(/, משקל$/) })
      await expect(wpad).toBeVisible()
      await shot('workout-keypad-weight')
      await small('workout-keypad', async () => {})
      for (const ch of '72.5')
        await wpad
          .getByRole('button', {
            name: ch === '.' ? x('נקודה עשרונית') : ch,
            exact: true,
          })
          .click()
      await wpad.getByRole('button', { name: x('הבא'), exact: true }).click()
      const rpad = page.getByRole('region', { name: rx(/, חזרות$/) })
      for (const ch of '8') await rpad.getByRole('button', { name: ch, exact: true }).click()
      await shot('workout-keypad-reps')
      // "✓ רישום": saves, ticks set 2 and starts the rest in one tap (the keypad closes).
      await rpad.getByRole('button', { name: x('רישום'), exact: true }).click()
      await expect(rpad).toBeHidden()
      await expect(page.getByRole('region', { name: x('טיימר מנוחה'), exact: true })).toBeVisible()
      await shot('workout-set-done-rest-dock')
      // Typing during the rest: the dock is a slim strip under the keypad.
      const weight3 = page.getByRole('button', { name: rx(/^משקל בסט 3(?::|$)/) }).first()
      await weight3.click()
      await expect(wpad).toBeVisible()
      await shot('workout-keypad-resting')
      await small('workout-keypad-resting', async () => {})
      await wpad.getByRole('button', { name: x('סגירת המקלדת') }).click()
      // One-tap ghost: set 3 ticked straight from its ghost values.
      await page.getByRole('button', { name: x('סימון סט 3 כבוצע'), exact: true }).first().click()
      await shot('workout-ghost-ticked')
      await scrollToBottom(page)
      await shot('workout-bottom')
    })
    await step('finish', async () => {
      await go('/workout')
      await page.getByRole('button', { name: x('סיום אימון'), exact: true }).first().click()
      const sheet = dialog(rx(/^סיום אימון/))
      await expect(sheet).toBeVisible()
      await shot('finish-sheet', { bottom: true })
      await small('finish-sheet', async () => {})
      // Two taps: a chip in the finish sheet saves the effort and finishes.
      await sheet.getByRole('radiogroup', { name: x('כמה קשה היה האימון?') }).getByRole('radio', { name: /^7/ }).click()
      await expect(page).toHaveURL(/#\/workout\/summary\/[^/]+$/)
      await page.waitForTimeout(600)
      await shot('summary', { bottom: true })
      await small('summary', async () => {})
      // No "Done": the Train tab goes back.
      await page.getByRole('navigation', { name: x('ניווט ראשי') }).getByRole('link', { name: x('היום'), exact: true }).click()
      await expect(page).toHaveURL(/#\/$/)
      await page.waitForTimeout(500)
      await shot('train-after-workout')
    })

    /* The weekly stretch, planned for today: Start from Train. */
    await step('stretch start', async () => {
      await go('/')
      const start = page.getByRole('region', { name: x('עוד היום') }).getByRole('button', { name: rx(/^התחלת /) }).first()
      await shot('train-stretch-card')
      await start.click()
      await page.waitForTimeout(1200)
      await shot('stretch-first-start-sheet')
      // The first stretch session asks for the dominant hand and the backhand once.
      const sheet = page.getByRole('dialog').first()
      if (await sheet.isVisible().catch(() => false)) {
        await sheet.getByRole('button', { name: x('המשך'), exact: true }).click()
        await page.waitForTimeout(1200)
      }
      await shot('stretch-session')
    })

    /* A live activity (last: it leaves a live card on Train). */
    await step('live activity', async () => {
      await go('/')
      await page.getByRole('button', { name: x('הוספת פעילות'), exact: true }).click()
      await dialog(x('הוספת פעילות')).getByRole('button', { name: x('התחלה עכשיו'), exact: true }).click()
      await shot('start-activity-picker')
      await page.getByRole('dialog').getByRole('button', { name: x('ריצה'), exact: true }).click()
      await expect(page).toHaveURL(/#\/activity\/live/)
      await page.waitForTimeout(1500)
      await shot('activity-live')
      await page.getByRole('button', { name: x('סיום'), exact: true }).first().click()
      await page.waitForTimeout(800)
      await shot('activity-live-end', { bottom: true })
    })

    /*
     * 3.2.0 (D71, D73): with a Garmin companion (a stand-in bridge, so this step runs last), a
     * phone-only activity says Garmin counts only what starts on the watch; the watch page's rep
     * counting row. Hebrew, then English.
     */
    await step('garmin note', async () => {
      await page.addInitScript(() => {
        ;(window as unknown as Record<string, unknown>).__spotterWatchMetrics = {
          getWatchMetrics: async ({ sid }: { sid: string }) => ({ sid, lines: [], segments: [], latest: null, rec: null, upTo: 0 }),
          ackWatchMetrics: async () => ({ left: 0 }),
          dropWatchMetrics: async () => ({ dropped: 0 }),
          setGarminRecording: async () => undefined,
          openWatchApp: async () => ({ status: 'prompt-shown' }),
          getGarminStatus: async () => ({ state: 'connected', device: 'Forerunner 965', appOpen: false, watchApp: 'v3' }),
          addListener: async () => ({ remove: async () => undefined }),
        }
      })
      const setLocale = async (locale: 'he' | 'en') => {
        await go('/settings/general')
        await page.getByRole('button', { name: locale === 'en' ? /^שפה/ : /^Language/ }).click()
        await page.getByRole('dialog').getByRole('button', { name: locale === 'en' ? 'English' : 'עברית' }).click()
        await expect(page.locator('html')).toHaveAttribute('lang', locale)
        if (await page.getByRole('dialog').isVisible()) await page.keyboard.press('Escape')
      }
      const logRun = async (he: boolean) => {
        await go('/')
        await page.getByRole('button', { name: he ? 'הוספת פעילות' : 'Add activity', exact: true }).click()
        await dialog(he ? 'הוספת פעילות' : 'Add activity').getByRole('button', { name: he ? 'ריצה' : 'Run', exact: true }).click()
        await expect(page).toHaveURL(/#\/activity\/new\/run/)
        await expect(page.locator('[data-garmin-note]')).toBeVisible()
      }
      await page.reload()
      await logRun(true)
      await shot('activity-form-garmin-note')
      await small('activity-form-garmin-note', () => logRun(true))
      // The stopwatch: an earlier step may have left one running; else start a run.
      await go('/activity/live')
      if (!(await page.locator('[data-garmin-note]').isVisible())) {
        await go('/')
        await page.getByRole('button', { name: 'הוספת פעילות', exact: true }).click()
        await dialog('הוספת פעילות').getByRole('button', { name: 'התחלה עכשיו', exact: true }).click()
        await page.getByRole('dialog').getByRole('button', { name: 'ריצה', exact: true }).click()
        await expect(page).toHaveURL(/#\/activity\/live/)
      }
      await expect(page.locator('[data-garmin-note]')).toBeVisible()
      await page.waitForTimeout(1500)
      await shot('activity-live-garmin-note')
      await small('activity-live-garmin-note', () => go('/activity/live'))
      await go('/settings/watch')
      await page.getByRole('switch', { name: /^ספירת חזרות/ }).evaluate((el) => el.scrollIntoView({ block: 'center' }))
      await shot('settings-watch-rep-count')
      await small('settings-watch-rep-count', async () => {
        await go('/settings/watch')
        await page.getByRole('switch', { name: /^ספירת חזרות/ }).evaluate((el) => el.scrollIntoView({ block: 'center' }))
      })
      await setLocale('en')
      await go('/activity/live')
      await shot('en-activity-live-garmin-note')
      await go('/settings/watch')
      await page.getByRole('switch', { name: /^Count reps/ }).evaluate((el) => el.scrollIntoView({ block: 'center' }))
      await shot('en-settings-watch-rep-count')
      await small('en-settings-watch-rep-count', async () => {
        await go('/settings/watch')
        await page.getByRole('switch', { name: /^Count reps/ }).evaluate((el) => el.scrollIntoView({ block: 'center' }))
      })
      await logRun(false)
      await shot('en-activity-form-garmin-note')
      await setLocale('he')
    })

    /* The dev gallery is a route too. */
    await step('dev ui', async () => {
      await go('/dev/ui')
      await shot('dev-ui')
    })
  })
})
