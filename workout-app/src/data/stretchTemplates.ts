/**
 * The six bundled stretch routines (V3-SPEC §9.2, docs/v3-research/stretching.md §5): T1, T2-A,
 * T2-B, T3 and Quick 5, and since 3.1.0 the weekly whole-body session T4 (V3-SPEC §9.8,
 * docs/v31-research/stretch-40.md §4). They are data only; `features/stretching/lib/seed.ts` turns
 * them into `StretchRoutine` rows in the `routines` table (never into a program).
 *
 * Timing (the research script): T1 gets 5 s to get ready before each item and 3 s between sides;
 * T2, T3 and Quick 5 get 10 s and 5 s. An item takes
 *   get-ready + the sum of its holds + (sets - 1) × the gap between sets.
 * No-equipment substitutions (decision 32) keep the research doses, so the times below are the
 * research times: T1 9.0 min (7.6 min was "without the band items"; the wall and no-band versions
 * stay in, so it is 9.0), T2-A 6.6, T2-B 6.9, T3 18.8 (17.6 without the raise; 20.1 with the opt-in
 * sleeper), Quick 5 5.0. The test pins them within 5 %. T4 (10 s and 5 s) is 39.75 min, 41.0 with
 * the opt-in sleeper; its test pins it inside 38–42 min and checks that it covers every region.
 */
import type { LocalizedText, StretchRole } from '@/core/types'

export type SidePolicy = 'both' | 'dominant-extra' | 'dominant-only'

/** One item of a template. */
export interface TemplateSlot {
  item: string
  /** Hold or time box, seconds. Missing = the item's own default. */
  hold?: number
  /** Rounds of both sides (or sets of a one-sided item). Default 1. */
  rounds?: number
  /** Default 'both' for a per-side item. */
  policy?: SidePolicy
  /** Extra dominant sets for 'dominant-extra' (default 1). */
  extra?: number
  /** PNF cycles per side: each cycle is one set (5 s gentle push, then a deeper stretch). */
  pnf?: number
}

export interface StretchTemplate {
  /** Also the routine's `templateId`. */
  id: string
  role: StretchRole
  name: LocalizedText
  /** One line, evidence-safe (§9.1). */
  blurb: LocalizedText
  /** Seconds to get ready before an item (the transition). */
  prepSec: number
  /** Seconds between two sets of an item (the side switch). */
  gapSec: number
  /** false = guide only, no Garmin recording (T1: Garmin's Tennis activity starts straight after). */
  record: boolean
  /** A cool-down is offered after the lifting workout of this name ("A", "B"). */
  offerFor?: string
  /** The research total, seconds, for the ±5 % test. */
  researchSec: number
  /** One honest line on what to expect (shown on the Stretching list and the routine page). */
  expect?: LocalizedText
  slots: TemplateSlot[]
}

const t = (he: string, en: string, fr: string): LocalizedText => ({ he, en, fr })

export const STRETCH_TEMPLATES: readonly StretchTemplate[] = [
  {
    id: 't1-pre-tennis',
    role: 'warm-up',
    name: t('חימום לפני טניס', 'Pre-tennis warm-up', 'Échauffement avant le tennis'),
    blurb: t(
      'חימום דינמי בלי החזקות סטטיות, בזמנים קבועים. השעון מוביל והטלפון נשאר בתיק.',
      'A dynamic warm-up with no static holds, every item on a timer. The watch leads and the phone stays in the bag.',
      'Un échauffement dynamique sans maintien statique, chaque exercice minuté. La montre guide, le téléphone reste dans le sac.',
    ),
    prepSec: 5,
    gapSec: 3,
    record: false,
    researchSec: 542,
    slots: [
      { item: 'raise-court' },
      { item: 'leg-swing-sagittal' },
      { item: 'leg-swing-frontal' },
      { item: 'lunge-rotation' },
      { item: 'arm-circles' },
      { item: 'band-er-0' },
      { item: 'band-pull-apart' },
      { item: 'single-leg-balance' },
      { item: 'pogo' },
      { item: 'split-step-sprint' },
      { item: 'lateral-bound' },
      { item: 'shadow-strokes' },
    ],
  },
  {
    id: 't2-a-cooldown',
    role: 'cool-down',
    name: t('שחרור אחרי A', 'Cool-down after A', 'Retour au calme après A'),
    blurb: t(
      'כתף אחורית, חזה ושורש כף היד אחרי אימון A. טווח תנועה והרגשה בגוף.',
      'Back of the shoulder, chest and wrists after workout A. Range of motion and how the body feels.',
      'Arrière de l’épaule, pectoraux et poignets après la séance A. Amplitude et ressenti.',
    ),
    prepSec: 10,
    gapSec: 5,
    record: true,
    offerFor: 'A',
    researchSec: 398,
    slots: [
      { item: 'cross-body-shoulder', hold: 30, policy: 'dominant-extra', extra: 1 },
      { item: 'doorway-pec-low' },
      { item: 'wrist-flexor' },
      { item: 'wrist-extensor' },
      { item: 'thread-the-needle' },
    ],
  },
  {
    id: 't2-b-cooldown',
    role: 'cool-down',
    name: t('שחרור אחרי B', 'Cool-down after B', 'Retour au calme après B'),
    blurb: t(
      'שוקיים, מכופפי ירך, ירך אחורית וישבן אחרי אימון B. טווח תנועה והרגשה בגוף.',
      'Calves, hip flexors, hamstrings and glutes after workout B. Range of motion and how the body feels.',
      'Mollets, fléchisseurs de hanche, ischio-jambiers et fessiers après la séance B. Amplitude et ressenti.',
    ),
    prepSec: 10,
    gapSec: 5,
    record: true,
    offerFor: 'B',
    researchSec: 415,
    slots: [
      { item: 'cross-body-shoulder', hold: 30, policy: 'dominant-only' },
      { item: 'calf-wall-straight' },
      { item: 'calf-wall-bent' },
      { item: 'half-kneeling-hip-flexor' },
      { item: 'supine-hamstring' },
      { item: 'figure-4' },
    ],
  },
  {
    id: 't3-mobility',
    role: 'mobility',
    name: t('ניידות', 'Mobility', 'Mobilité'),
    blurb: t(
      'סשן של כ‑19 דקות, פעם או פעמיים בשבוע: כתף, ירכיים, שוקיים, שורש כף היד וגב עליון.',
      'About 19 minutes, once or twice a week: shoulder, hips, calves, wrists and upper back.',
      'Environ 19 minutes, une ou deux fois par semaine : épaule, hanches, mollets, poignets et haut du dos.',
    ),
    prepSec: 10,
    gapSec: 5,
    record: true,
    researchSec: 1128,
    slots: [
      { item: 'raise-easy' },
      { item: 'cross-body-shoulder', hold: 45, policy: 'dominant-extra', extra: 1 },
      { item: 'cossack-squat' },
      { item: 'calf-wall-straight' },
      { item: 'calf-wall-bent' },
      { item: 'wrist-flexor' },
      { item: 'wrist-extensor' },
      { item: 'half-kneeling-hip-flexor', pnf: 2 },
      { item: 'thread-the-needle' },
      { item: 'hip-90-90' },
      { item: 'supine-hamstring', pnf: 2 },
      { item: 'figure-4', hold: 45 },
    ],
  },
  {
    id: 'quick-5',
    role: 'quick',
    name: t('5 דקות', 'Quick 5', 'Express 5 min'),
    blurb: t(
      'ארבעת היעדים העיקריים ב‑5 דקות, ביום בלי אימון. בלי תזכורות.',
      'The four main targets in 5 minutes, on a day without a workout. No reminders.',
      'Les quatre zones prioritaires en 5 minutes, un jour sans séance. Sans rappels.',
    ),
    prepSec: 10,
    gapSec: 5,
    record: true,
    researchSec: 300,
    slots: [
      { item: 'cross-body-shoulder', hold: 30, policy: 'dominant-only', rounds: 2 },
      { item: 'half-kneeling-hip-flexor' },
      { item: 'supine-hamstring' },
      { item: 'calf-wall-bent' },
    ],
  },
  {
    // 3.1.0, docs/v31-research/stretch-40.md §3–§4: once a week, about 40 minutes, every region.
    // Static holds (PNF only on the hamstrings), one long hold per side: 60 s for every region and
    // 75 s for the priority targets, the dominant shoulder 60 + 60 s. Standing, then the wall, then
    // kneeling, then the floor; no raise (a warm-up adds nothing to the gain, §2.7).
    id: 't4-full-40',
    role: 'mobility',
    name: t('מתיחות לכל הגוף', 'Full-body stretch', 'Étirements corps entier'),
    blurb: t(
      'כל הגוף בסשן אחד בשבוע: צוואר, כתפיים, ידיים, גב, ירכיים ושוקיים. החזקות ארוכות, ויותר זמן לכתף הדומיננטית, לירכיים, לשוקיים ולאמות.',
      'The whole body in one weekly session: neck, shoulders, arms, back, hips and calves. Long holds, with more time for the dominant shoulder, the hips, the calves and the forearms.',
      'Tout le corps en une séance par semaine : cou, épaules, bras, dos, hanches et mollets. Maintiens longs, avec plus de temps pour l’épaule dominante, les hanches, les mollets et les avant-bras.',
    ),
    expect: t(
      'פעם בשבוע עדיף על כלום, אבל כנראה משפר את טווח התנועה פחות מאותו זמן שמחולק על כמה ימים.',
      'Once a week beats nothing, but probably gains less range than the same time spread over several days.',
      'Une fois par semaine vaut mieux que rien, mais fait probablement gagner moins d’amplitude que le même temps réparti sur plusieurs jours.',
    ),
    prepSec: 10,
    gapSec: 5,
    record: true,
    researchSec: 2385,
    slots: [
      // standing
      { item: 'neck-side', hold: 60 },
      { item: 'overhead-triceps', hold: 60 },
      { item: 'cross-body-shoulder', hold: 60, policy: 'dominant-extra', extra: 1 },
      { item: 'wrist-flexor', hold: 75 },
      { item: 'wrist-extensor', hold: 75 },
      // at the wall
      { item: 'doorway-pec-low', hold: 60 },
      { item: 'calf-wall-straight', hold: 75 },
      { item: 'calf-wall-bent', hold: 75 },
      { item: 'couch-stretch', hold: 75 },
      // kneeling
      { item: 'thread-the-needle', hold: 60 },
      { item: 'kneeling-lat-bench', hold: 90 },
      // sitting
      { item: 'butterfly', hold: 60, rounds: 2 },
      { item: 'hip-90-90', hold: 60 },
      // lying
      { item: 'supine-hamstring', pnf: 3 },
      { item: 'figure-4', hold: 75 },
      { item: 'supine-twist', hold: 60 },
    ],
  },
]

/**
 * The bundled routines the opt-in modified sleeper joins, and the item it follows in each. T3 (the
 * v3 research): right after the cross-body stretch. T4: the sleeper is side-lying, so it joins the
 * floor part after the supine twist; after the cross-body stretch it would send the lifter down to
 * the floor and back up between the standing items (stretch-40.md §2.7, §4).
 */
export const SLEEPER_AFTER: Readonly<Record<string, string>> = {
  't3-mobility': 'cross-body-shoulder',
  't4-full-40': 'supine-twist',
}

/** The bundled routines the opt-in modified sleeper joins. */
export const SLEEPER_TEMPLATES: readonly string[] = Object.keys(SLEEPER_AFTER)

/** The opt-in modified sleeper slot of the mobility and whole-body routines (dominant arm only, 2 × 30 s, pain-free). */
export const SLEEPER_SLOT: TemplateSlot = { item: 'sleeper-modified', hold: 30, policy: 'dominant-only', rounds: 2 }

export const getTemplate = (id: string | undefined): StretchTemplate | undefined => STRETCH_TEMPLATES.find((x) => x.id === id)
