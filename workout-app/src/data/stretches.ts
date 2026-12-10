/**
 * The stretch, mobility and drill items (V3-SPEC §9.3, docs/v3-research/stretching.md §6): library
 * `ExerciseDef`s with kind 'stretch' | 'mobility' | 'drill', group 'mobility', empty primary and
 * secondary (so weekly volume never sees them) and `stretched` (what the still tints).
 *
 * Ids are the research slugs, which is also what the stills lookup (`stretchStill`) expects.
 *
 * The owner has NO equipment (decision 32: bodyweight, floor and wall only), so every strap, band,
 * bench, door-frame and weight item is its no-equipment version. The ids stay the research slugs
 * (the committed stills are keyed by them); the names and cues say the real set-up:
 *   3  doorway-pec-low        forearm on a wall instead of a door frame
 *   4  kneeling-lat-bench     kneeling on the floor, hands on the floor, instead of elbows on a bench
 *   6  couch-stretch          shin up a wall (already the wall version)
 *   7  supine-hamstring       both hands behind the thigh instead of a strap or towel
 *   15 cossack-squat          bodyweight, no goblet weight
 *   17 raise-easy             marching or an easy jog on the spot instead of a bike or a rope
 *   18, 19 leg swings         a hand on a wall instead of a fence
 *   24 band-er-0              the back of the hand and forearm pressed into a wall (an isometric
 *                             external rotation) instead of a band
 *   25 band-pull-apart        the pull-apart without a band: arms apart and the shoulder blades squeezed
 * Each substitution keeps the dose of the research script, so the template times do not change
 * (stretchTemplates.ts recomputes them and a test pins them to the research within 5 %).
 *
 * Hebrew names review (the §6.1 drafts, decision 42). Changed because they did not sound natural:
 *   13 "השחלת מחט (סיבוב גב עליון בשש נקודות)" -> "השחלת מחט על ארבע (סיבוב גב עליון)" (על ארבע is the
 *      word; "שש נקודות" means nothing here)
 *   20 "מכרע הליכה עם סיבוב גו" -> "לאנג׳ בהליכה עם סיבוב גו" (לאנג׳ is what gyms say)
 *   14 "החלפות והרמות" -> "מעברים והרמות"
 *   6  "מתיחת ספה" -> "מתיחת ירך קדמית בקיר" (there is no couch)
 *   17, 24, 25, 3, 4, 7: renamed for the no-equipment versions above
 *   30 "חבטות צל והגשות צל" -> "חבטות והגשות צל, בלי כדור"
 * The rest of the drafts stand.
 *
 * Copy rules (§9.1): "range of motion and how it feels"; never "prevents injury", never "speeds
 * recovery"; D14 gender-neutral Hebrew (infinitive or impersonal, never אתה / שלך / לך).
 */
import type { ExerciseContent, ExerciseDef, ExerciseKind, LocalizedText, MuscleId, RichCue } from '@/core/types'

/** How the stills show an item (stretching.md §6.1 "Visual"); 'text' = the on-court drills, no picture. */
export type StretchVisual = 'single' | 'arrow' | 'strip' | 'text'

/** S static hold, P static with a PNF variant, M controlled mobility reps, D dynamic, A activation. */
export type StretchCode = 'S' | 'P' | 'M' | 'D' | 'A'

/** The priority targets of the weekly soft target (stretching.md §5.4). */
export type StretchTargetId = 'shoulder-post' | 'hip-flexors' | 'hamstrings' | 'hip-rotators' | 'gastrocnemius' | 'soleus' | 'wrist-flexors' | 'wrist-extensors'

/** What the library keeps beside the ExerciseDef (hold, sides, safety, grade, substitution). */
export interface StretchMeta {
  /** Research item number (§6.1). */
  n: number
  code: StretchCode
  visual: StretchVisual
  /** The priority target the item's seconds count toward. */
  target?: StretchTargetId
  /** The dose in words: "30 s per side". */
  dose: LocalizedText
  /** "When to stop" (contraindications): shown on the item's page and in the preview sheet. */
  stop: LocalizedText[]
  /** The no-equipment set-up, when the research item needed equipment. */
  substitution?: LocalizedText
  /** Not in any bundled template: offered when editing a routine. */
  alt?: boolean
  /** Off until Settings turns it on (the modified sleeper). */
  optIn?: boolean
  /** Evidence grade of the research table. */
  grade: string
}

export interface StretchItem extends ExerciseDef {
  kind: ExerciseKind
}

const t = (he: string, en: string): LocalizedText => ({ he, en })

interface Spec {
  id: string
  n: number
  code: StretchCode
  kind: ExerciseKind
  name: LocalizedText
  aliases?: LocalizedText[]
  /** Hold or time box, seconds. */
  sec: number
  /** Gap between sides in the templates that use this item's default, seconds. */
  side?: LocalizedText
  stretched?: MuscleId[]
  target?: StretchTargetId
  dose: LocalizedText
  setup: LocalizedText
  /** Steps; the first two may carry a "why" (the cue sheet's "?"). */
  steps: Array<[LocalizedText, LocalizedText?]>
  stop: LocalizedText[]
  note?: LocalizedText
  substitution?: LocalizedText
  visual: StretchVisual
  alt?: boolean
  optIn?: boolean
  grade: string
  pnf?: boolean
  equipmentNote?: LocalizedText
  breathing?: LocalizedText
}

const BREATHE = t('לנשום לאט ובעדינות. לא לקפץ.', 'Breathe slowly. No bouncing.')
const PNF_CUE = (he: string, en: string) => ({ pushSec: 5, cue: t(he, en) })

const SPECS: Spec[] = [
  {
    id: 'cross-body-shoulder', n: 1, code: 'S', kind: 'stretch', sec: 30, grade: 'B', visual: 'single',
    name: t('מתיחת כתף אחורית, יד חוצה', 'Cross-body posterior shoulder stretch'),
    aliases: [t('מתיחת כתף חוצה', 'Cross-arm shoulder stretch')],
    side: t('היד שנמשכת לרוחב החזה', 'The arm being pulled across'),
    stretched: ['rear-delts', 'upper-back'], target: 'shoulder-post',
    dose: t('30 שנ׳ לכל צד (45 שנ׳ בניידות)', '30 s per side (45 s in the mobility session)'),
    setup: t('לעמוד זקוף, רגליים ברוחב הירכיים.', 'Stand tall, feet hip-width apart.'),
    steps: [
      [t('להעביר את היד לרוחב החזה בגובה הכתף ולהחזיק אותה מעל המרפק ביד השנייה.', 'Bring the arm across at shoulder height and hold it just above the elbow with the other hand.'), t('הגובה של הכתף שומר על המתיחה בגב הכתף ולא בחזית.', 'Shoulder height keeps the stretch at the back of the shoulder, not the front.')],
      [t('השכמה נשארת אחורה ולמטה, בלי לתת לכתף להחליק קדימה.', 'Keep the shoulder blade back and down; do not let the shoulder slide forward.'), t('כשהשכמה נשארת במקומה, המתיחה מגיעה לגב הכתף ולא הולכת לאיבוד בתנועה של כל הכתף.', 'With the shoulder blade held still, the stretch reaches the back of the shoulder instead of the whole shoulder just moving.')],
      [t('למשוך בעדינות עד שמורגשת מתיחה בגב הכתף, לא בחזית.', 'Pull gently until the stretch is felt at the back of the shoulder, not the front.')],
    ],
    stop: [
      t('צביטה בחזית הכתף או בחלקה העליון: להוריד את היד או להפסיק.', 'A pinch at the front or top of the shoulder: lower the arm, or stop.'),
      t('פריקה או חוסר יציבות בכתף בעבר, או כאב חד בכתף.', 'A past dislocation or an unstable shoulder, or sharp shoulder pain.'),
    ],
  },
  {
    id: 'sleeper-modified', n: 2, code: 'S', kind: 'stretch', sec: 30, grade: 'A−', visual: 'single', optIn: true,
    name: t('מתיחת סליפר מותאמת', 'Modified sleeper stretch'),
    aliases: [t('שכיבה על הצד', 'Side-lying shoulder stretch')],
    side: t('היד שעל הרצפה', 'The arm on the floor'),
    stretched: ['rear-delts'], target: 'shoulder-post',
    dose: t('30 שנ׳, צד דומיננטי בלבד, בלי כאב', '30 s, dominant side only, pain-free'),
    setup: t('לשכב על הצד שנמתח, גלגול של 20–30 מעלות לאחור (זה ה״מותאם״).', 'Lie on the side being stretched, rolled back 20–30 degrees (the "modified" part).'),
    steps: [
      [t('המרפק בגובה הכתף, מכופף 90 מעלות.', 'Elbow at shoulder height, bent 90 degrees.')],
      [t('ביד השנייה להנמיך את האמה לכיוון הרצפה, עדין מאוד.', 'With the other hand, ease the forearm toward the floor, very gently.'), t('בלי כאב: אם מורגשת צביטה, מפסיקים. זו מתיחה שלא מתאימה לכל כתף.', 'Pain-free only: a pinch means stop. This stretch does not suit every shoulder.')],
    ],
    stop: [
      t('כאב בחזית הכתף, סימני צביטה או חוסר יציבות: לא לעשות.', 'Any pain at the front of the shoulder, a pinching feel or instability: skip it.'),
      t('כאב בשכיבה על הצד עם היד קדימה, או פריקה בעבר: המתיחה לא מתאימה.', 'Pain lying on the side with the arm forward, or a past dislocation: this stretch is not suitable.'),
    ],
    note: t('כבויה כברירת מחדל. מופעלת רק בהגדרות המתיחות, ורק בלי כאב.', 'Off by default. Turned on only in the stretching settings, and only pain-free.'),
  },
  {
    id: 'doorway-pec-low', n: 3, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת חזה בקיר, מרפק נמוך', 'Low wall pec stretch'),
    aliases: [t('מתיחת חזה במשקוף', 'Doorway pec stretch')],
    side: t('היד שעל הקיר', 'The arm on the wall'),
    stretched: ['chest', 'front-delts'],
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('לעמוד ליד קיר, האמה על הקיר והמרפק מתחת לגובה הכתף (45–60 מעלות).', 'Stand beside a wall, forearm on the wall with the elbow below shoulder height (45–60 degrees).'),
    steps: [
      [t('לצעוד קדימה בעדינות עד שמורגשת מתיחה בחזה.', 'Step through gently until the stretch is felt across the chest.'), t('מרפק נמוך מגן על חזית הכתף. גובה כתף ומעלה מעמיס עליה.', 'A low elbow spares the front of the shoulder. Shoulder height and above loads it.')],
      [t('הצלעות נשארות למטה, בלי לקשת את הגב.', 'Keep the ribs down; do not arch the back.')],
    ],
    stop: [
      t('חוסר יציבות בחזית הכתף, או נימול שיורד ליד: להפסיק.', 'An unstable front of the shoulder, or tingling down the hand: stop.'),
      t('לא ביד הדומיננטית בגובה כתף או למעלה.', 'Never at shoulder height or above on the dominant arm.'),
    ],
    substitution: t('קיר במקום משקוף.', 'A wall instead of a door frame.'),
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'kneeling-lat-bench', n: 4, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single', alt: true,
    name: t('מתיחת גב רחב בכריעה על הרצפה', 'Kneeling lat stretch on the floor'),
    aliases: [t('מתיחת גב רחב', 'Lat stretch')],
    stretched: ['lats', 'triceps'],
    dose: t('30–45 שנ׳, שתי הידיים', '30–45 s, both arms'),
    setup: t('לכרוע על הרצפה, הישבן לכיוון העקבים והידיים ישרות קדימה על הרצפה.', 'Kneel on the floor, hips toward the heels and both arms straight ahead on the floor.'),
    steps: [
      [t('להשפיל את החזה לכיוון הרצפה, בין הידיים.', 'Let the chest sink toward the floor, between the arms.')],
      [t('לנשום אל הצלעות בצדדים.', 'Breathe into the ribs at the sides.')],
    ],
    stop: [t('כאב בכתף כשהידיים מעל הראש: להפסיק.', 'Shoulder pain with the arms overhead: stop.')],
    substitution: t('הרצפה במקום ספסל.', 'The floor instead of a bench.'),
  },
  {
    id: 'half-kneeling-hip-flexor', n: 5, code: 'P', kind: 'stretch', sec: 30, grade: 'C', visual: 'single', pnf: true,
    name: t('מתיחת מכופפי הירך בכריעה על ברך אחת', 'Half-kneeling hip-flexor stretch'),
    aliases: [t('מכופפי ירך', 'Hip flexor')],
    side: t('הרגל האחורית, שהברך שלה על הרצפה', 'The kneeling (back) leg'),
    stretched: ['hip-flexors', 'quads'], target: 'hip-flexors',
    dose: t('30 שנ׳ לכל צד, או 2 מחזורי PNF', '30 s per side, or 2 PNF cycles'),
    setup: t('כריעה על ברך אחת, על משטח רך (מזרן או בגד מקופל). הרגל השנייה קדימה, כף הרגל על הרצפה.', 'Kneel on one knee on something soft (a mat or a folded sweatshirt), the other foot flat in front.'),
    steps: [
      [t('להטות את האגן אחורה ולכווץ את הישבן של הרגל האחורית.', 'Tuck the pelvis and squeeze the back-leg glute.'), t('הטיית האגן היא מה שמעבירה את המתיחה לחזית הירך ולא לגב התחתון.', 'Tucking the pelvis moves the stretch to the front of the hip instead of the low back.')],
      [t('לזוז קדימה רק עד שחזית הירך נמתחת. אפשר להרים את היד שבצד הרגל האחורית מעלה ולהישען הצידה.', 'Shift forward only until the front of the hip pulls. The same-side arm can reach up and over.')],
      [t('PNF: ללחוץ את הברך האחורית לרצפה בעדינות 5 שניות, לשחרר, לנשוף ולזוז קצת קדימה.', 'PNF: press the back knee into the floor gently for 5 s, relax, breathe out and shift a little further.')],
    ],
    stop: [
      t('כאב בברך על המשטח: להוסיף ריפוד או להפסיק.', 'Knee pain on the pad: add padding, or stop.'),
      t('כאב בגב התחתון כשהגב מתקשת: להשאיר את האגן מוטה.', 'Low-back pain when the back arches: keep the pelvis tucked.'),
    ],
    breathing: BREATHE,
  },
  {
    id: 'couch-stretch', n: 6, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single', alt: true,
    name: t('מתיחת ירך קדמית בקיר', 'Wall quad and hip-flexor stretch'),
    aliases: [t('מתיחת ספה', 'Couch stretch')],
    side: t('הרגל שליד הקיר', 'The leg against the wall'),
    stretched: ['quads', 'hip-flexors'], target: 'hip-flexors',
    dose: t('30–45 שנ׳ לכל צד', '30–45 s per side'),
    setup: t('ברך אחורית ליד הקיר, השוק על הקיר. הרגל השנייה קדימה.', 'Back knee near the wall with the shin up the wall; the other foot ahead.'),
    steps: [
      [t('להטות את האגן אחורה.', 'Tuck the pelvis.')],
      [t('להזדקף רק כמה שנוח.', 'Come upright only as far as is comfortable.')],
    ],
    stop: [t('כאב בכפית הברך או בברך בכיפוף עמוק: להפסיק.', 'Kneecap or knee pain in deep bending: stop.')],
    substitution: t('הקיר משמש במקום ספה.', 'The wall stands in for a couch.'),
  },
  {
    id: 'supine-hamstring', n: 7, code: 'P', kind: 'stretch', sec: 30, grade: 'B', visual: 'single', pnf: true,
    name: t('מתיחת ירך אחורית בשכיבה', 'Supine hamstring stretch'),
    aliases: [t('מתיחת שרירי הירך האחוריים', 'Hamstring stretch'), t('מתיחה עם רצועה', 'Strap hamstring stretch')],
    side: t('הרגל המורמת', 'The raised leg'),
    stretched: ['hamstrings'], target: 'hamstrings',
    dose: t('30 שנ׳ לכל צד, או 2 מחזורי PNF', '30 s per side, or 2 PNF cycles'),
    setup: t('לשכב על הגב. שתי הידיים מאחורי הירך של הרגל המורמת. הרגל השנייה ישרה על הרצפה.', 'Lie on the back with both hands behind the thigh of the raised leg and the other leg straight on the floor.'),
    steps: [
      [t('לישר את הברך כמעט עד הסוף, עד שמורגשת מתיחה בגב הירך.', 'Straighten the knee almost fully until the back of the thigh pulls.'), t('ברך כמעט ישרה, לא נעולה, מותחת את הירך האחורית בלי להעמיס על הברך.', 'A nearly straight knee, not locked, stretches the hamstring without loading the knee.')],
      [t('PNF: ללחוץ את העקב לאחור לתוך הידיים בעדינות 5 שניות, לשחרר, לנשוף ולקרב את הרגל קצת.', 'PNF: press the heel gently back into the hands for 5 s, relax, breathe out and draw the leg a little closer.')],
    ],
    stop: [
      t('עקצוץ או צריבה לאורך הרגל: לכופף את הברך ולהקל.', 'Tingling or burning down the leg: bend the knee and ease off.'),
      t('קרע טרי בשריר: לחכות עד שמתירים.', 'A recent muscle tear: wait until cleared.'),
    ],
    substitution: t('הידיים מאחורי הירך במקום רצועה או מגבת.', 'Hands behind the thigh instead of a strap or a towel.'),
    breathing: BREATHE,
  },
  {
    id: 'figure-4', n: 8, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת ״ארבע״ בשכיבה', 'Supine figure-4 stretch'),
    aliases: [t('מתיחת הישבן', 'Glute stretch')],
    side: t('הרגל שחוצה', 'The crossed leg'),
    stretched: ['glutes'], target: 'hip-rotators',
    dose: t('30 שנ׳ לכל צד (45 בניידות)', '30 s per side (45 s in the mobility session)'),
    setup: t('לשכב על הגב, ברכיים כפופות. להניח קרסול אחד על הברך הנגדית, כף הרגל כפופה.', 'Lie on the back, knees bent. Cross one ankle over the opposite knee, the foot flexed.'),
    steps: [
      [t('למשוך את הירך התחתונה לכיוון החזה.', 'Pull the bottom thigh toward the chest.'), t('כף רגל כפופה שומרת על הברך מפני פיתול.', 'A flexed foot keeps the knee out of torsion.')],
      [t('האגן נשאר שטוח על הרצפה.', 'Keep the pelvis flat on the floor.')],
    ],
    stop: [
      t('כאב בברך: להשאיר את כף הרגל כפופה ולהקל.', 'Knee pain: keep the foot flexed and ease off.'),
      t('צביטה בחזית הירך: להפסיק.', 'A pinch at the front of the hip: stop.'),
    ],
  },
  {
    id: 'calf-wall-straight', n: 9, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת שוק בקיר, ברך ישרה', 'Wall calf stretch, straight knee'),
    aliases: [t('מתיחת תאומים', 'Gastrocnemius stretch')],
    side: t('הרגל האחורית', 'The back leg'),
    stretched: ['calves'], target: 'gastrocnemius',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('הידיים על הקיר. הרגל האחורית ישרה, העקב על הרצפה והבהונות קדימה.', 'Hands on the wall. The back leg straight, heel down, toes forward.'),
    steps: [
      [t('להטות את הגוף לכיוון הקיר, בקו ישר מהעקב עד הראש.', 'Lean the body toward the wall in one line from the heel to the head.'), t('ברך ישרה מותחת את שריר התאומים. ברך כפופה (הפריט הבא) עוברת לשריר שמתחתיו.', 'A straight knee stretches the gastrocnemius. A bent knee (the next item) shifts to the muscle beneath it.')],
      [t('לא לתת לקשת כף הרגל להתמוטט.', 'Do not let the arch of the foot collapse.')],
    ],
    stop: [
      t('כאב בעקב, במקום שבו גיד אכילס נצמד לעצם: לא להעמיק.', 'Pain at the heel where the Achilles attaches: do not go deeper.'),
      t('קרע טרי בשוק: לדלג.', 'A recent calf tear: skip it.'),
    ],
  },
  {
    id: 'calf-wall-bent', n: 10, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת שוק בקיר, ברך כפופה', 'Wall calf stretch, bent knee'),
    aliases: [t('מתיחת סולאוס', 'Soleus stretch')],
    side: t('הרגל האחורית', 'The back leg'),
    stretched: ['calves'], target: 'soleus',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('כמו המתיחה הקודמת, אבל הברך האחורית כפופה והעקב נשאר על הרצפה.', 'As in the previous stretch, but with the back knee bent and the heel staying down.'),
    steps: [
      [t('לכופף את הברך האחורית קדימה בלי להרים את העקב.', 'Bend the back knee forward without lifting the heel.'), t('כשהברך כפופה, המתיחה עוברת לשריר העמוק יותר בשוק ולקרסול.', 'With the knee bent, the stretch moves to the deeper calf muscle and the ankle.')],
      [t('קשת כף הרגל נשארת מורמת.', 'Keep the arch of the foot lifted.')],
    ],
    stop: [t('כאב בעקב או בגיד אכילס: לא להעמיק.', 'Pain at the heel or the Achilles: do not go deeper.')],
  },
  {
    id: 'wrist-flexor', n: 11, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת כופפי שורש כף היד', 'Wrist-flexor stretch'),
    side: t('היד הנמתחת', 'The stretched arm'),
    stretched: ['forearms'], target: 'wrist-flexors',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('היד ישרה קדימה, כף היד כלפי חוץ והאצבעות כלפי מעלה.', 'Arm straight ahead, palm facing out, fingers pointing up.'),
    steps: [
      [t('מרפק ישר. ביד השנייה למשוך את האצבעות לאחור בעדינות.', 'Elbow straight. With the other hand, pull the fingers back gently.'), t('המרפק הישר מעביר את המתיחה לשרירי האמה בצד כף היד.', 'A straight elbow passes the stretch to the forearm muscles on the palm side.')],
      [t('בלי כאב, 30 שניות.', 'No pain, 30 seconds.')],
    ],
    stop: [
      t('כאב חד במרפק או באמה: ללחוץ בעדינות בלבד.', 'Sharp pain at the elbow or forearm: only press gently.'),
      t('כאב בצד הזרתי של שורש היד: לא לכופף בכוח.', 'Pain on the little-finger side of the wrist: do not force it.'),
    ],
  },
  {
    id: 'wrist-extensor', n: 12, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת פושטי שורש כף היד', 'Wrist-extensor stretch'),
    side: t('היד הנמתחת', 'The stretched arm'),
    stretched: ['forearms'], target: 'wrist-extensors',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('היד ישרה קדימה, אגרוף רפוי וכף היד כלפי מטה.', 'Arm straight ahead, a soft fist, palm facing down.'),
    steps: [
      [t('ביד השנייה לכופף את שורש כף היד כלפי מטה ולסובב אותו מעט פנימה.', 'With the other hand, bend the wrist down and turn it slightly in.'), t('הסיבוב הקל פנימה מגיע לשריר שמחזיק את שורש כף היד בטניס.', 'The slight inward turn reaches the muscle that holds the wrist in tennis strokes.')],
      [t('מרפק ישר, בלי כאב.', 'Elbow straight, no pain.')],
    ],
    stop: [
      t('כאב חד בצד החיצוני או הפנימי של המרפק: ללחוץ בעדינות בלבד.', 'Sharp pain on the outer or inner side of the elbow: only press gently.'),
      t('חיכוך כואב בצד הזרתי של שורש היד: לא להכריח.', 'A painful snap on the little-finger side of the wrist: do not force it.'),
    ],
  },
  {
    id: 'thread-the-needle', n: 13, code: 'M', kind: 'mobility', sec: 24, grade: 'C', visual: 'strip',
    name: t('השחלת מחט על ארבע (סיבוב גב עליון)', 'Thread the needle (quadruped T-spine rotation)'),
    aliases: [t('סיבוב גב עליון', 'Thoracic rotation')],
    side: t('היד שעוברת מתחת לגוף', 'The arm that threads under'),
    stretched: ['upper-back', 'obliques'],
    dose: t('6 חזרות איטיות לכל צד', '6 slow reps per side'),
    setup: t('על ארבע, האגן מעל הברכיים והידיים מתחת לכתפיים.', 'On hands and knees, hips over knees, hands under the shoulders.'),
    steps: [
      [t('להחליק יד אחת מתחת לגוף, כף היד כלפי מעלה, והכתף לכיוון הרצפה.', 'Slide one arm under the body palm up, the shoulder toward the floor.'), t('הכתף שיורדת לרצפה מסובבת את הגב העליון, לא את הגב התחתון.', 'The shoulder going to the floor turns the upper back, not the low back.')],
      [t('אחר כך לפתוח את היד לתקרה ולעקוב אחריה עם העיניים.', 'Then open the arm toward the ceiling, following the hand with the eyes.'), t('המבט שמוביל את התנועה עוזר לסיבוב להגיע עד הסוף בלי כוח.', 'A gaze that leads the movement helps the rotation reach its end without force.')],
      [t('לנוע לאט ולנשוף בסוף הטווח.', 'Move slowly and breathe out at the end of the range.')],
    ],
    stop: [
      t('כאב בשורש כף היד או בברך: אגרוף או כרית.', 'Wrist or knee pain: use a fist or a cushion.'),
      t('כאב חד בגב: להפסיק.', 'Sharp back pain: stop.'),
    ],
  },
  {
    id: 'hip-90-90', n: 14, code: 'M', kind: 'mobility', sec: 60, grade: 'C', visual: 'strip',
    name: t('90/90 לירכיים: מעברים והרמות', '90/90 hip switches and lift-offs'),
    aliases: [t('תשעים תשעים', '90 90')],
    stretched: ['glutes', 'adductors'],
    dose: t('60 שנ׳: 8 מעברים ו-5 הרמות לכל צד', '60 s: 8 switches and 5 lift-offs per side'),
    setup: t('לשבת עם שתי הברכיים כפופות 90 מעלות, אחת מלפנים ואחת לצד.', 'Sit with both knees bent at 90 degrees, one in front and one to the side.'),
    steps: [
      [t('לעבור צד בהפיכת הברכיים, בלי הידיים אם אפשר.', 'Switch sides by turning the knees over, without the hands if possible.'), t('המעבר בלי ידיים מכריח את הירך עצמה לעבוד בסיבוב.', 'Switching without the hands makes the hip itself do the rotation.')],
      [t('הרמה: להרים את כף הרגל האחורית כמה סנטימטרים, כשהברך נשארת למטה.', 'Lift-off: lift the back foot a few centimetres while the knee stays down.')],
    ],
    stop: [
      t('צביטה בחזית הירך: להקטין את הטווח.', 'A pinch at the front of the hip: reduce the range.'),
      t('כאב בברך מהסיבוב: להקל.', 'Knee pain from the rotation: ease off.'),
    ],
  },
  {
    id: 'cossack-squat', n: 15, code: 'M', kind: 'mobility', sec: 30, grade: 'A−', visual: 'strip',
    name: t('סקוואט קוזאק', 'Cossack squat'),
    side: t('הרגל שמתיישבים עליה', 'The leg being sat into'),
    stretched: ['adductors', 'glutes'],
    dose: t('2 × 30 שנ׳, לסירוגין, עצירה של 2 שנ׳ למטה', '2 × 30 s, alternating, a 2 s pause at the bottom'),
    setup: t('עמידה רחבה. משקל גוף בלבד.', 'A wide stance. Bodyweight only.'),
    steps: [
      [t('להתיישב לתוך ירך אחת, העקב למטה. הרגל השנייה ישרה והבהונות כלפי מעלה.', 'Sit into one hip with that heel down; the other leg straight with the toes up.'), t('הרגל הישרה מותחת את הירך הפנימית, והרגל המתכופפת עובדת בטווח מלא.', 'The straight leg stretches the inner thigh while the bending leg works through its full range.')],
      [t('לעצור 2 שניות למטה ולחזור לעמידה.', 'Pause 2 s at the bottom and return to standing.')],
    ],
    stop: [
      t('כאב בברך או בירך: להקטין את העומק.', 'Knee or hip pain: reduce the depth.'),
      t('מתיחה במפשעה בשבועות האחרונים: להיזהר.', 'A groin strain in recent weeks: take care.'),
    ],
    substitution: t('משקל גוף בלבד, בלי משקולת.', 'Bodyweight only, no goblet weight.'),
  },
  {
    id: 'raise-court', n: 16, code: 'D', kind: 'drill', sec: 90, grade: 'C', visual: 'text',
    name: t('חימום: ריצה קלה, דילוגים, צעדי צד וקריוקה', 'Raise: jog, skips, side shuffle, carioca'),
    dose: t('90 שנ׳, עם רמז להחלפת תרגיל כל 30 שנ׳', '90 s, a cue to change drill every 30 s'),
    setup: t('על המגרש, בקצב קל.', 'On court, at an easy pace.'),
    steps: [[t('בקצב שאפשר לדבר בו. להחליף תרגיל בכל רמז.', 'An easy, conversational pace. Change the drill at each cue.')]],
    stop: [t('אין מגבלה מיוחדת. כאב חד: להפסיק.', 'No specific limit. Sharp pain: stop.')],
  },
  {
    id: 'raise-easy', n: 17, code: 'D', kind: 'drill', sec: 60, grade: 'C', visual: 'text',
    name: t('חימום קל: צעידה או ריצה קלה במקום', 'Easy raise: marching or an easy jog on the spot'),
    aliases: [t('חימום קל: אופניים, חבל או הליכה', 'Easy raise: bike, rope or walking')],
    dose: t('60 שנ׳', '60 s'),
    setup: t('לעמוד במקום פנוי.', 'Stand in a clear space.'),
    steps: [[t('לצעוד או לרוץ קל במקום, עם הרמת ברכיים והנעת ידיים, עד שמתחממים.', 'March or jog lightly on the spot, with knee lifts and arm swings, until warm.')]],
    stop: [t('אין מגבלה מיוחדת.', 'No specific limit.')],
    substitution: t('צעידה או ריצה קלה במקום, במקום אופניים או חבל.', 'Marching or an easy jog on the spot instead of a bike or a rope.'),
    note: t('אחרי טניס אפשר לדלג.', 'Can be skipped right after tennis.'),
  },
  {
    id: 'leg-swing-sagittal', n: 18, code: 'D', kind: 'drill', sec: 20, grade: 'B', visual: 'arrow',
    name: t('הנפות רגל קדימה-אחורה', 'Front-to-back leg swings'),
    side: t('הרגל המתנדנדת', 'The swinging leg'),
    stretched: ['hip-flexors', 'hamstrings'],
    dose: t('20 שנ׳ לכל צד (כ-10 הנפות)', '20 s per side (about 10 swings)'),
    setup: t('לעמוד עם יד אחת על הקיר.', 'Stand with one hand on a wall.'),
    steps: [
      [t('הנפות מבוקרות שגדלות לאורך הסט. לעמוד זקוף, בלי לקפוץ בסוף הטווח.', 'Controlled swings that grow over the set. Stand tall; no bouncing at the end of the range.')],
    ],
    stop: [t('קרע טרי בירך האחורית או במפשעה: להקטין את הטווח.', 'A recent hamstring or groin strain: use a smaller range.')],
    substitution: t('יד על הקיר במקום גדר.', 'A hand on a wall instead of a fence.'),
  },
  {
    id: 'leg-swing-frontal', n: 19, code: 'D', kind: 'drill', sec: 20, grade: 'B', visual: 'arrow',
    name: t('הנפות רגל לצדדים', 'Side-to-side leg swings'),
    side: t('הרגל המתנדנדת', 'The swinging leg'),
    stretched: ['adductors', 'abductors'],
    dose: t('20 שנ׳ לכל צד', '20 s per side'),
    setup: t('לעמוד מול הקיר עם שתי הידיים עליו.', 'Face a wall with both hands on it.'),
    steps: [[t('הנפות מבוקרות לרוחב הגוף, שגדלות לאורך הסט. בלי קפיצה בסוף הטווח.', 'Controlled swings across the body that grow over the set. No bouncing at the end.')]],
    stop: [t('קרע טרי במפשעה: להקטין את הטווח.', 'A recent groin strain: use a smaller range.')],
    substitution: t('ידיים על הקיר במקום גדר.', 'Hands on a wall instead of a fence.'),
  },
  {
    id: 'lunge-rotation', n: 20, code: 'D', kind: 'drill', sec: 40, grade: 'B', visual: 'strip',
    name: t('לאנג׳ בהליכה עם סיבוב גו', 'Walking lunge with rotation'),
    aliases: [t('מכרע הליכה', 'Walking lunge')],
    stretched: ['hip-flexors', 'obliques'],
    dose: t('40 שנ׳ (כ-5 לכל צד, לסירוגין)', '40 s (about 5 per side, alternating)'),
    setup: t('מקום פנוי של כמה צעדים.', 'A clear space of a few steps.'),
    steps: [
      [t('צעד ארוך קדימה, ולסובב את החזה לכיוון הרגל הקדמית.', 'A long step forward, rotating the chest toward the front leg.'), t('הסיבוב לכיוון הרגל הקדמית הוא הסיבוב שחבטות הטניס צריכות.', 'Rotating toward the front leg is the rotation tennis strokes ask for.')],
      [t('הברך הקדמית נשארת מעל כף הרגל.', 'Keep the front knee over the foot.')],
    ],
    stop: [t('כאב בברך בלאנג׳: להקטין את העומק.', 'Knee pain when lunging: reduce the depth.')],
  },
  {
    id: 'arm-circles', n: 21, code: 'D', kind: 'drill', sec: 30, grade: 'C', visual: 'arrow',
    name: t('סיבובי ידיים והנפות ידיים חוצות', 'Arm circles and cross-body swings'),
    stretched: ['front-delts', 'side-delts', 'rear-delts'],
    dose: t('30 שנ׳', '30 s'),
    setup: t('לעמוד זקוף.', 'Stand tall.'),
    steps: [[t('סיבובים קטנים שגדלים, בשני הכיוונים, ואחר כך הנפות רפויות לרוחב החזה.', 'Small circles that grow, in both directions, then relaxed swings across the chest.')]],
    stop: [t('כאב בכתף מעל הראש: להישאר מתחת לגובה הכתף.', 'Shoulder pain overhead: stay below shoulder height.')],
  },
  {
    id: 'worlds-greatest', n: 22, code: 'D', kind: 'drill', sec: 30, grade: 'C', visual: 'strip', alt: true,
    name: t('״המתיחה הגדולה בעולם״', 'World’s greatest stretch'),
    side: t('הרגל הקדמית', 'The front leg'),
    stretched: ['hip-flexors', 'adductors', 'upper-back'],
    dose: t('3 חזרות לכל צד', '3 reps per side'),
    setup: t('עמידת לאנג׳.', 'A lunge position.'),
    steps: [
      [t('להוריד את המרפק שבצד הרגל הקדמית לכיוון כף הרגל.', 'Drop the same-side elbow toward the instep.')],
      [t('לסובב את אותה יד לשמיים, ואז לישר את הרגל הקדמית.', 'Rotate that arm up to the sky, then straighten the front leg.')],
    ],
    stop: [t('כאב בברך או בגב: לדלג.', 'Knee or back pain: skip it.')],
  },
  {
    id: 'inchworm', n: 23, code: 'D', kind: 'drill', sec: 30, grade: 'C', visual: 'strip', alt: true,
    name: t('הליכת תולעת', 'Inchworm'),
    stretched: ['hamstrings', 'calves'],
    dose: t('3 חזרות', '3 reps'),
    setup: t('לעמוד זקוף, רגליים צמודות.', 'Stand tall, feet together.'),
    steps: [[t('להתכופף קדימה, ללכת עם הידיים עד קרש, ואז ללכת עם הרגליים לידיים כשהברכיים רכות.', 'Hinge down, walk the hands out to a plank, then walk the feet in with soft knees.')]],
    stop: [t('כאב בשורש כף היד או בגב: לדלג.', 'Wrist or back pain: skip it.')],
  },
  {
    id: 'band-er-0', n: 24, code: 'A', kind: 'drill', sec: 25, grade: 'B', visual: 'arrow',
    name: t('סיבוב חיצוני של הכתף בלחיצה לקיר', 'Wall external rotation at the side'),
    aliases: [t('סיבוב חיצוני עם גומייה', 'Band external rotation')],
    side: t('היד העובדת', 'The working arm'),
    dose: t('25 שנ׳ לכל צד (כ-12 לחיצות)', '25 s per side (about 12 presses)'),
    setup: t('לעמוד עם הצד לקיר. מרפק כפוף 90 מעלות, צמוד לגוף, מגבת מקופלת בין המרפק לצלעות.', 'Stand sideways to a wall, elbow bent 90 degrees and tucked in, a folded towel between the elbow and the ribs.'),
    steps: [
      [t('ללחוץ את גב כף היד והאמה לקיר, כאילו מסובבים את האמה החוצה, 2 שניות, ולשחרר לאט.', 'Press the back of the hand and forearm into the wall as if rotating the forearm outward for 2 s, then release slowly.'), t('הלחיצה לקיר מפעילה את שרירי הכתף שמסובבים אותה החוצה.', 'Pressing into the wall activates the muscles that turn the shoulder outward.')],
      [t('המרפק נשאר צמוד לגוף.', 'Keep the elbow tucked in.')],
    ],
    stop: [t('כאב בסיבוב: להפסיק.', 'Pain on rotation: stop.')],
    substitution: t('לחיצה לקיר במקום גומייה.', 'Pressing into a wall instead of a band.'),
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'band-pull-apart', n: 25, code: 'A', kind: 'drill', sec: 25, grade: 'C', visual: 'arrow',
    name: t('פתיחת ידיים וצביטת שכמות', 'Arm pull-apart and shoulder-blade squeeze'),
    aliases: [t('פתיחת גומייה', 'Band pull-apart')],
    stretched: [],
    dose: t('25 שנ׳ (כ-15 חזרות)', '25 s (about 15 reps)'),
    setup: t('לעמוד זקוף, ידיים ישרות קדימה בגובה החזה, כפות הידיים כלפי מטה.', 'Stand tall, arms straight ahead at chest height, palms facing down.'),
    steps: [
      [t('לפתוח את הידיים לצדדים עד שהן בקו אחד, ולצבוט את השכמות זו לזו. בלי להרים כתפיים.', 'Open the arms to the sides until they are in one line and squeeze the shoulder blades together. No shrugging.'), t('הצביטה בלי להרים כתפיים מפעילה את שרירי הגב העליון.', 'Squeezing without shrugging works the upper-back muscles.')],
    ],
    stop: [t('אין מגבלה מיוחדת.', 'No specific limit.')],
    substitution: t('בלי גומייה: מדמיינים התנגדות.', 'Without a band: imagine the resistance.'),
  },
  {
    id: 'single-leg-balance', n: 26, code: 'A', kind: 'drill', sec: 15, grade: 'A', visual: 'single',
    name: t('שיווי משקל על רגל אחת', 'Single-leg balance'),
    side: t('הרגל שעומדים עליה', 'The standing leg'),
    stretched: [],
    dose: t('15 שנ׳ לכל צד', '15 s per side'),
    setup: t('לעמוד על רגל אחת, ברך רכה.', 'Stand on one leg with a soft knee.'),
    steps: [[t('מבט קדימה. אפשר להתקדם לעיניים עצומות או להסבת ראש.', 'Eyes forward. Progress with eyes closed or a head turn.')]],
    stop: [t('אין מגבלה מיוחדת. להישאר ליד קיר אם יש חשש לאבד שיווי משקל.', 'No specific limit. Stay near a wall if balance is a worry.')],
  },
  {
    id: 'pogo', n: 27, code: 'A', kind: 'drill', sec: 25, grade: 'B', visual: 'text',
    name: t('ניתורי פוגו', 'Pogo hops'),
    dose: t('25 שנ׳ (2 × 10)', '25 s (2 × 10)'),
    setup: t('לעמוד זקוף.', 'Stand tall.'),
    steps: [[t('קרסוליים נוקשים, מגע קצר עם הקרקע וגובה קטן.', 'Stiff ankles, quick ground contacts, small height.')]],
    stop: [t('כאב בגיד אכילס, בשוק או בברך: לדלג.', 'Achilles, calf or knee pain: skip it.')],
  },
  {
    id: 'split-step-sprint', n: 28, code: 'A', kind: 'drill', sec: 40, grade: 'B', visual: 'text',
    name: t('ספליט-סטפ וזינוק קצר', 'Split step and short reactive sprint'),
    dose: t('40 שנ׳ (4–6 חזרות)', '40 s (4–6 reps)'),
    setup: t('על המגרש, עם מקום לזנק 3–5 מטרים.', 'On court, with 3–5 m to sprint.'),
    steps: [[t('ספליט-סטפ כאילו היריב חובט, זינוק של 3–5 מטרים לצד שבוחרים, וחזרה בהליכה.', 'A split step as if the opponent hits, a 3–5 m sprint to the side of your choice, and walk back.')]],
    stop: [t('כאב בכל אחת מהרגליים: לדלג.', 'Any pain in a leg: skip it.')],
  },
  {
    id: 'lateral-bound', n: 29, code: 'A', kind: 'drill', sec: 20, grade: 'B', visual: 'text',
    name: t('ניתורים לצדדים', 'Lateral bounds'),
    dose: t('20 שנ׳ (3 לכל צד)', '20 s (3 per side)'),
    setup: t('לעמוד זקוף, רגליים ברוחב הירכיים.', 'Stand tall, feet hip-width apart.'),
    steps: [[t('לדחוף מהרגל החיצונית ולעצור את הנחיתה שנייה.', 'Push off the outside leg and hold the landing for 1 s.')]],
    stop: [t('קרסול לא יציב בלי עבודת שיווי משקל קודם: לדלג.', 'An unstable ankle with no balance work yet: skip it.')],
  },
  {
    id: 'shadow-strokes', n: 30, code: 'A', kind: 'drill', sec: 40, grade: 'B', visual: 'text',
    name: t('חבטות והגשות צל, בלי כדור', 'Shadow strokes and serves'),
    dose: t('40 שנ׳', '40 s'),
    setup: t('עם המחבט או בלעדיו.', 'With the racket or without it.'),
    steps: [[t('פורהנד, בקהנד והגשה, מ-50% עד 90% מהמהירות.', 'Forehand, backhand and serve, from 50% to 90% speed.')]],
    stop: [t('כאב בכתף בהגשה: להקטין את המהירות או לדלג.', 'Shoulder pain on the serve: slow down or skip it.')],
  },
  /*
   * 31–34 (3.1.0, docs/v31-research/stretch-40.md §5): the regions of the weekly whole-body session
   * that had no fitting static stretch: the neck, all three heads of the triceps, the lower back in
   * rotation, and the adductors as a static hold (the Cossack squat is a bodyweight drill).
   */
  {
    id: 'neck-side', n: 31, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת צוואר לצד', 'Side neck stretch'),
    aliases: [t('מתיחת טרפז עליון', 'Upper-trap stretch')],
    side: t('הצד שנמתח (הכתף שנשארת למטה)', 'The stretched side (the shoulder kept down)'),
    stretched: ['traps'],
    dose: t('30–60 שנ׳ לכל צד', '30–60 s per side'),
    setup: t('לעמוד זקוף. היד של הצד הנמתח תלויה למטה והכתף רחוקה מהאוזן.', 'Stand tall. The arm on the stretched side hangs down, the shoulder away from the ear.'),
    steps: [
      [t('להטות את הראש לאט לצד השני, האוזן לכיוון הכתף.', 'Slowly tilt the head to the other side, the ear toward the shoulder.'), t('הכתף שנשארת למטה היא מה שיוצר את המתיחה בצד הצוואר.', 'The shoulder staying down is what makes the stretch at the side of the neck.')],
      [t('להניח את היד השנייה על הראש ולתת למשקל שלה להוסיף מעט, בלי למשוך.', 'Rest the other hand on the head and let its weight add a little, without pulling.'), t('הצוואר רגיש: משקל היד מספיק.', 'The neck is sensitive: the weight of the hand is enough.')],
      [t('לסובב מעט את האף לכיוון בית השחי כדי להעביר את המתיחה אחורה.', 'Turn the nose a little toward the armpit to move the stretch further back.')],
    ],
    stop: [
      t('עקצוץ, נימול או כאב שיורד ליד: להפסיק.', 'Tingling, numbness or pain running down the arm: stop.'),
      t('סחרחורת או כאב חד בצוואר: להפסיק.', 'Dizziness or sharp neck pain: stop.'),
    ],
    breathing: BREATHE,
  },
  {
    id: 'overhead-triceps', n: 32, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת יד אחורית מעל הראש', 'Overhead triceps stretch'),
    aliases: [t('מתיחת טרייספס', 'Triceps stretch')],
    side: t('היד המכופפת מעל הראש', 'The bent arm overhead'),
    stretched: ['triceps', 'lats'],
    dose: t('30–60 שנ׳ לכל צד', '30–60 s per side'),
    setup: t('לעמוד זקוף. להרים יד אחת מעל הראש ולכופף את המרפק, כך שכף היד יורדת אל בין השכמות.', 'Stand tall. Raise one arm overhead and bend the elbow so the hand drops between the shoulder blades.'),
    steps: [
      [t('ביד השנייה לדחוף את המרפק בעדינות לאחור ולכיוון הראש.', 'With the other hand, ease the elbow back and toward the head.'), t('מרפק כפוף עד הסוף והיד מעל הראש מותחים את שלושת הראשים של היד האחורית, ובדרך גם את הגב הרחב.', 'A fully bent elbow with the arm overhead stretches all three heads of the triceps, and the lat along the way.')],
      [t('הצלעות נשארות למטה, בלי לקשת את הגב.', 'Keep the ribs down; do not arch the back.'), t('קשת בגב מורידה את המתיחה מהיד.', 'Arching the back takes the stretch out of the arm.')],
      [t('אפשר להטות מעט את הגו לצד השני כדי להעמיק בצד הגב.', 'Leaning the trunk a little to the other side deepens it along the side of the back.')],
    ],
    stop: [
      t('צביטה בחלק העליון של הכתף: להוריד מעט את המרפק.', 'A pinch at the top of the shoulder: lower the elbow a little.'),
      t('כאב במרפק: להקל.', 'Elbow pain: ease off.'),
    ],
  },
  {
    id: 'butterfly', n: 33, code: 'S', kind: 'stretch', sec: 60, grade: 'C', visual: 'single',
    name: t('מתיחת פרפר בישיבה', 'Seated butterfly stretch'),
    aliases: [t('מתיחת מקרבים', 'Adductor stretch')],
    stretched: ['adductors'],
    dose: t('60 שנ׳, פעמיים (שתי הרגליים יחד)', '60 s, twice (both legs at once)'),
    setup: t('לשבת זקוף על הרצפה, כפות הרגליים צמודות זו לזו והברכיים פתוחות לצדדים.', 'Sit tall on the floor with the soles of the feet together and the knees open to the sides.'),
    steps: [
      [t('להחזיק את כפות הרגליים ולקרב את העקבים לגוף כמה שנוח.', 'Hold the feet and draw the heels in as far as is comfortable.'), t('עקבים קרובים מותחים את המקרבים הקצרים. עקבים רחוקים יותר מעבירים את המתיחה לאורך הירך הפנימית.', 'Heels close in stretch the short adductors. Heels farther out move the stretch along the inner thigh.')],
      [t('להישען קדימה מהירכיים עם גב ארוך, והמרפקים לוחצים בעדינות על הברכיים.', 'Lean forward from the hips with a long back, the elbows pressing gently on the knees.'), t('ההטיה מהירכיים, ולא עיגול הגב, היא מה שמעמיקה את המתיחה בירך הפנימית.', 'Hinging at the hips, not rounding the back, is what deepens the stretch in the inner thigh.')],
    ],
    stop: [
      t('כאב במפשעה או בברך: להרחיק את העקבים ולהקל.', 'Pain in the groin or the knee: move the heels out and ease off.'),
      t('מתיחה במפשעה בשבועות האחרונים: רק בעדינות.', 'A groin strain in recent weeks: gently only.'),
    ],
    breathing: BREATHE,
  },
  {
    id: 'supine-twist', n: 34, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('סיבוב גו בשכיבה', 'Supine knee-drop twist'),
    aliases: [t('סיבוב גב תחתון', 'Lying spinal twist')],
    side: t('היד הפרושה על הרצפה (הברכיים יורדות לצד השני)', 'The arm out on the floor (the knees drop the other way)'),
    stretched: ['lower-back', 'obliques', 'glutes'],
    dose: t('30–60 שנ׳ לכל צד', '30–60 s per side'),
    setup: t('לשכב על הגב, ברכיים כפופות וכפות הרגליים על הרצפה. יד אחת פרושה לצד בגובה הכתף.', 'Lie on the back, knees bent and feet on the floor. One arm out to the side at shoulder height.'),
    steps: [
      [t('להוריד את שתי הברכיים יחד לצד השני, לאט.', 'Lower both knees together to the other side, slowly.'), t('האגן מסתובב והחזה נשאר על הרצפה, כך שהסיבוב נמתח בגב התחתון ובצד הגוף.', 'The pelvis turns while the chest stays down, so the twist stretches the low back and the side of the trunk.')],
      [t('הכתף של היד הפרושה נשארת על הרצפה. היד השנייה יכולה לנוח על הברך העליונה.', 'Keep the shoulder of the outstretched arm on the floor. The other hand can rest on the top knee.'), t('כשהכתף נשארת למטה, הסיבוב לא בורח לכתף.', 'With that shoulder down, the twist does not escape into the shoulder.')],
      [t('לנשום לאט ולתת לברכיים לשקוע עם כל נשיפה.', 'Breathe slowly and let the knees sink with each breath out.')],
    ],
    stop: [
      t('כאב שמקרין לרגל, עקצוץ או נימול: להפסיק.', 'Pain spreading into the leg, tingling or numbness: stop.'),
      t('כאב חד בגב התחתון: להקטין את הטווח או להפסיק.', 'Sharp low-back pain: reduce the range, or stop.'),
    ],
  },
]

/** The same cue the machine shows in a PNF hold. */
const PNF_CUES: Record<string, ReturnType<typeof PNF_CUE>> = {
  'half-kneeling-hip-flexor': PNF_CUE('לחיצה עדינה של הברך האחורית לרצפה, כרבע מהכוח. אחר כך שחרור, נשיפה והעמקה קלה.', 'Press the back knee gently into the floor, about a quarter of your strength. Then relax, breathe out and go a little deeper.'),
  'supine-hamstring': PNF_CUE('לחיצה עדינה של העקב לתוך הידיים, כרבע מהכוח. אחר כך שחרור, נשיפה וקירוב הרגל קצת.', 'Press the heel gently into the hands, about a quarter of your strength. Then relax, breathe out and draw the leg a little closer.'),
}

function contentOf(s: Spec): ExerciseContent {
  const steps = s.steps.map(([step]) => step)
  const rich: RichCue[] = s.steps
    .map(([step, why], i): RichCue | null => (why ? { id: `step-${i + 1}`, text: step, detail: why } : null))
    .filter((r): r is RichCue => r !== null)
  const pick = (k: 'he' | 'en', list: LocalizedText[]) => list.map((x) => x[k])
  const notes = s.note ?? s.substitution
  return {
    setup: { he: [s.setup.he], en: [s.setup.en] },
    execution: { he: pick('he', steps), en: pick('en', steps) },
    cues: { he: pick('he', steps.slice(0, 3)), en: pick('en', steps.slice(0, 3)) },
    mistakes: { he: pick('he', s.stop), en: pick('en', s.stop) },
    ...(s.breathing ? { breathing: s.breathing } : {}),
    ...(notes ? { notes } : {}),
    ...(rich.length ? { richCues: rich } : {}),
  }
}

function itemOf(s: Spec): StretchItem {
  const perSide = !!s.side
  return {
    id: s.id,
    name: s.name,
    ...(s.aliases ? { aliases: { he: s.aliases.map((a) => a.he), en: s.aliases.map((a) => a.en) } } : {}),
    equipment: 'bodyweight',
    category: 'isolation',
    group: 'mobility',
    primary: [],
    secondary: [],
    logType: 'duration',
    repRange: [s.sec, s.sec],
    // The gap between sides (the templates set their own on the slot).
    restSec: 5,
    incrementKg: 0,
    animation: null,
    content: contentOf(s),
    kind: s.kind,
    ...(perSide ? { perSide: true, sideRef: s.side } : {}),
    ...(s.stretched ? { stretched: s.stretched } : {}),
    hold: { defaultSec: s.sec, ...(s.pnf && PNF_CUES[s.id] ? { pnf: PNF_CUES[s.id] } : {}) },
    ...(s.equipmentNote ? { equipmentNote: s.equipmentNote } : {}),
  }
}

/** Every stretch, mobility and drill item (34: the 30 of the v3 research, then 31–34 of 3.1.0), in research order. */
export const STRETCH_ITEMS: readonly StretchItem[] = SPECS.map(itemOf)

const META: Record<string, StretchMeta> = Object.fromEntries(
  SPECS.map((s) => [
    s.id,
    {
      n: s.n,
      code: s.code,
      visual: s.visual,
      ...(s.target ? { target: s.target } : {}),
      dose: s.dose,
      stop: s.stop,
      ...(s.substitution ? { substitution: s.substitution } : {}),
      ...(s.alt ? { alt: true } : {}),
      ...(s.optIn ? { optIn: true } : {}),
      grade: s.grade,
    } satisfies StretchMeta,
  ]),
)

const BY_ID = new Map(STRETCH_ITEMS.map((e) => [e.id, e]))

/** A stretch item by id (sync); undefined for any other exercise. */
export const getStretchItem = (id: string): StretchItem | undefined => BY_ID.get(id)

/** True for a bundled stretch, mobility or drill item. */
export const isStretchItem = (id: string): boolean => BY_ID.has(id)

/** The extra data of a stretch item (dose, "when to stop", substitution, grade). */
export const stretchMeta = (id: string): StretchMeta | undefined => META[id]

/** True for an ExerciseDef of kind stretch / mobility / drill (a bundled item). */
export const isStretchKind = (e: Pick<ExerciseDef, 'kind'> | undefined | null): boolean => !!e?.kind && e.kind !== 'strength'

/**
 * The priority targets (stretching.md §5.4) with their names and the items whose seconds count
 * toward them. `dominance`: the shoulder target is shown as dominant / other (the dominant arm
 * gets the extra sets); every other target is shown per side.
 */
export interface StretchTarget {
  id: StretchTargetId
  name: LocalizedText
  items: readonly string[]
  dominance: boolean
}

export const STRETCH_TARGETS: readonly StretchTarget[] = [
  { id: 'shoulder-post', name: t('כתף אחורית', 'Posterior shoulder'), items: ['cross-body-shoulder', 'sleeper-modified'], dominance: true },
  { id: 'hip-flexors', name: t('מכופפי ירך', 'Hip flexors'), items: ['half-kneeling-hip-flexor', 'couch-stretch'], dominance: false },
  { id: 'hamstrings', name: t('ירך אחורית', 'Hamstrings'), items: ['supine-hamstring'], dominance: false },
  { id: 'hip-rotators', name: t('מסובבי ירך חיצוניים', 'Hip external rotators'), items: ['figure-4'], dominance: false },
  { id: 'gastrocnemius', name: t('תאומים', 'Gastrocnemius'), items: ['calf-wall-straight'], dominance: false },
  { id: 'soleus', name: t('סולאוס', 'Soleus'), items: ['calf-wall-bent'], dominance: false },
  { id: 'wrist-flexors', name: t('כופפי שורש כף היד', 'Wrist flexors'), items: ['wrist-flexor'], dominance: false },
  { id: 'wrist-extensors', name: t('פושטי שורש כף היד', 'Wrist extensors'), items: ['wrist-extensor'], dominance: false },
]

/** The soft weekly target per priority target per side, seconds (about 5 minutes; never nagged). */
export const WEEKLY_TARGET_SEC = 300
