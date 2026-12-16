/**
 * Program templates. `myAB` is the owner's real program and is installed on
 * first run. Rep ranges / rests follow docs/research/training-science.md.
 */
import { uid } from '@/core/id'
import type { Locale, LocalizedText, Program, ProgramExercise, ProgramWorkout } from '@/core/types'

type Slot = [exerciseId: string, sets: number, repMin: number, repMax: number, restSec: number]

const slot = ([exerciseId, sets, repMin, repMax, restSec]: Slot): ProgramExercise => ({
  id: uid(),
  exerciseId,
  sets,
  repMin,
  repMax,
  restSec,
})

const workout = (name: string, focus: string, slots: Slot[]): ProgramWorkout => ({
  id: uid(),
  name,
  focus,
  exercises: slots.map(slot),
})

export interface ProgramTemplate {
  id: string
  name: LocalizedText
  description: LocalizedText
  /** Number of distinct workouts in the rotation. */
  split: string
  /** A fresh program from this template, in `locale`; it records `templateId` (= this id). */
  build: (locale: Locale) => Program
}

const program = (name: string, workouts: ProgramWorkout[]): Program => {
  const now = Date.now()
  return { id: uid(), name, workouts, createdAt: now, updatedAt: now }
}

const F = {
  he: {
    a: 'חזה · יד אחורית · כתפיים · בטן',
    b: 'גב · יד קדמית · רגליים',
    push: 'חזה · כתפיים · יד אחורית',
    pull: 'גב · יד קדמית · כתף אחורית',
    legs: 'רגליים · בטן',
    upper: 'פלג גוף עליון',
    lower: 'פלג גוף תחתון',
    full: 'כל הגוף',
  },
  en: {
    a: 'Chest · Triceps · Shoulders · Abs',
    b: 'Back · Biceps · Legs',
    push: 'Chest · Shoulders · Triceps',
    pull: 'Back · Biceps · Rear delts',
    legs: 'Legs · Core',
    upper: 'Upper body',
    lower: 'Lower body',
    full: 'Full body',
  },
  fr: {
    a: 'Pectoraux · Triceps · Épaules · Abdominaux',
    b: 'Dos · Biceps · Jambes',
    push: 'Pectoraux · Épaules · Triceps',
    pull: 'Dos · Biceps · Deltoïdes postérieurs',
    legs: 'Jambes · Sangle abdominale',
    upper: 'Haut du corps',
    lower: 'Bas du corps',
    full: 'Corps entier',
  },
}

const DEFS: ProgramTemplate[] = [
  {
    id: 'my-ab',
    name: { he: 'התוכנית שלי · A/B', en: 'My program · A/B', fr: 'Mon programme · A/B' },
    description: {
      he: 'חזה, יד אחורית, כתפיים ובטן מול גב, יד קדמית ורגליים. 4 סטים לתרגיל, מתח 8 סטים.',
      en: 'Chest, triceps, shoulders & abs vs. back, biceps & legs. 4 sets each, pull-ups 8 sets.',
      fr: 'Pectoraux, triceps, épaules et abdominaux en alternance avec dos, biceps et jambes. 4 séries par exercice, 8 pour les tractions.',
    },
    split: 'A/B',
    build: (l) =>
      program({ he: 'התוכנית שלי', en: 'My program', fr: 'Mon programme' }[l], [
        workout('A', F[l].a, [
          ['barbell-bench-press', 4, 6, 10, 180],
          ['decline-barbell-bench-press', 4, 8, 12, 150],
          ['pec-deck', 4, 10, 15, 90],
          ['rope-triceps-pushdown', 4, 10, 15, 90],
          ['overhead-cable-triceps-extension', 4, 10, 15, 90],
          ['cable-lateral-raise-bilateral', 4, 12, 20, 60],
          ['cable-reverse-fly', 4, 12, 20, 60],
          ['ab-crunch-machine', 4, 10, 15, 60],
        ]),
        workout('B', F[l].b, [
          ['pull-up', 8, 5, 12, 120],
          ['seated-cable-row', 4, 8, 12, 120],
          ['seated-dumbbell-curl', 4, 8, 12, 90],
          ['seated-hammer-curl', 4, 8, 12, 90],
          ['preacher-curl-machine', 4, 10, 15, 90],
          ['leg-press', 4, 8, 12, 150],
          ['leg-press-calf-raise', 4, 12, 20, 60],
          ['leg-extension', 4, 10, 15, 90],
          ['seated-leg-curl', 4, 10, 15, 90],
          ['hip-abduction-machine', 4, 12, 20, 60],
          ['hip-adduction-machine', 4, 12, 20, 60],
          ['back-extension-45', 4, 10, 15, 60],
          ['side-back-extension', 4, 12, 15, 60],
        ]),
      ]),
  },
  {
    id: 'ppl',
    name: { he: 'דחיפה · משיכה · רגליים', en: 'Push · Pull · Legs', fr: 'Poussée · Tirage · Jambes' },
    description: {
      he: 'פיצול ABC קלאסי. מתאים ל־3 עד 6 אימונים בשבוע.',
      en: 'Classic ABC split. Run it 3–6 days a week.',
      fr: 'Split ABC classique. De 3 à 6 séances par semaine.',
    },
    split: 'A/B/C',
    build: (l) =>
      program({ he: 'דחיפה · משיכה · רגליים', en: 'Push · Pull · Legs', fr: 'Poussée · Tirage · Jambes' }[l], [
        workout({ he: 'דחיפה', en: 'Push', fr: 'Poussée' }[l], F[l].push, [
          ['barbell-bench-press', 4, 6, 10, 180],
          ['incline-dumbbell-press', 3, 8, 12, 120],
          ['standing-overhead-press', 3, 6, 10, 180],
          ['cable-lateral-raise-bilateral', 3, 12, 20, 60],
          ['rope-triceps-pushdown', 3, 10, 15, 90],
          ['overhead-cable-triceps-extension', 3, 10, 15, 90],
        ]),
        workout({ he: 'משיכה', en: 'Pull', fr: 'Tirage' }[l], F[l].pull, [
          ['pull-up', 4, 5, 12, 120],
          ['barbell-bent-over-row', 3, 6, 10, 180],
          ['lat-pulldown', 3, 8, 12, 120],
          ['face-pull', 3, 12, 20, 60],
          ['barbell-curl', 3, 8, 12, 90],
          ['seated-hammer-curl', 3, 8, 12, 90],
        ]),
        workout({ he: 'רגליים', en: 'Legs', fr: 'Jambes' }[l], F[l].legs, [
          ['barbell-back-squat', 4, 5, 8, 180],
          ['romanian-deadlift', 3, 6, 10, 180],
          ['leg-press', 3, 8, 12, 150],
          ['seated-leg-curl', 3, 10, 15, 90],
          ['leg-press-calf-raise', 4, 12, 20, 60],
          ['hanging-leg-raise', 3, 8, 15, 60],
        ]),
      ]),
  },
  {
    id: 'upper-lower',
    name: { he: 'עליון · תחתון', en: 'Upper · Lower', fr: 'Haut · Bas' },
    description: {
      he: 'פיצול A/B של פלג גוף עליון ותחתון. 4 אימונים בשבוע.',
      en: 'Upper/lower A/B split. Four days a week.',
      fr: 'Split haut du corps / bas du corps en A/B. Quatre séances par semaine.',
    },
    split: 'A/B',
    build: (l) =>
      program({ he: 'עליון · תחתון', en: 'Upper · Lower', fr: 'Haut · Bas' }[l], [
        workout({ he: 'עליון', en: 'Upper', fr: 'Haut du corps' }[l], F[l].upper, [
          ['barbell-bench-press', 4, 6, 10, 180],
          ['barbell-bent-over-row', 4, 6, 10, 180],
          ['seated-dumbbell-shoulder-press', 3, 8, 12, 120],
          ['lat-pulldown', 3, 8, 12, 120],
          ['dumbbell-lateral-raise', 3, 12, 20, 60],
          ['barbell-curl', 3, 8, 12, 90],
          ['lying-ez-bar-skull-crusher', 3, 8, 12, 90],
        ]),
        workout({ he: 'תחתון', en: 'Lower', fr: 'Bas du corps' }[l], F[l].lower, [
          ['barbell-back-squat', 4, 5, 8, 180],
          ['romanian-deadlift', 3, 6, 10, 180],
          ['bulgarian-split-squat', 3, 8, 12, 90],
          ['leg-extension', 3, 10, 15, 90],
          ['seated-leg-curl', 3, 10, 15, 90],
          ['leg-press-calf-raise', 4, 12, 20, 60],
          ['plank', 3, 30, 60, 60],
        ]),
      ]),
  },
  {
    id: 'full-body',
    name: { he: 'כל הגוף', en: 'Full body', fr: 'Corps entier' },
    description: {
      he: 'אימון אחד שחוזר על עצמו, 2 עד 3 פעמים בשבוע. מתאים למתחילים.',
      en: 'One repeating session, 2–3 days a week. Great for beginners.',
      fr: 'Une seule séance qui se répète, 2 à 3 fois par semaine. Idéal pour débuter.',
    },
    split: 'A',
    build: (l) =>
      program({ he: 'כל הגוף', en: 'Full body', fr: 'Corps entier' }[l], [
        workout({ he: 'מלא', en: 'Full', fr: 'Corps entier' }[l], F[l].full, [
          ['barbell-back-squat', 3, 5, 8, 180],
          ['barbell-bench-press', 3, 6, 10, 180],
          ['lat-pulldown', 3, 8, 12, 120],
          ['romanian-deadlift', 3, 6, 10, 180],
          ['seated-dumbbell-shoulder-press', 2, 8, 12, 120],
          ['plank', 2, 30, 60, 60],
        ]),
      ]),
  },
]

/** Every program a template builds records its origin (Program.templateId). */
export const TEMPLATES: ProgramTemplate[] = DEFS.map((t) => ({ ...t, build: (l) => ({ ...t.build(l), templateId: t.id }) }))

export const DEFAULT_TEMPLATE_ID = 'my-ab'
