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
 * Professional names (3.2, D66): the two calf stretches are named after the muscle each one targets
 * ("מתיחת תאומים", "מתיחת סולאוס"), the neck stretch after the upper trapezius it stretches; the old
 * names stay as aliases. French names: src/data/namesFr.ts.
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
    setup: t('לעמוד זקוף, רגליים ברוחב הירכיים, החזה פונה קדימה.', 'Stand tall, feet hip-width apart, the chest facing forward.'),
    steps: [
      [
        t('להעביר את היד לרוחב החזה בגובה הכתף או מעט מתחתיו, ולאחוז בה מעל המרפק ביד השנייה.', 'Bring the arm across at or just below shoulder height and hold it above the elbow with the other hand.'),
        t('המשיכה לרוחב החזה מותחת את הכתף האחורית, את השרוול המסובב מאחור ואת הקפסולה האחורית של המפרק. בגובה הכתף המתיחה נופלת בעיקר על הכתף האחורית, ומעט מתחתיו – יותר על הקפסולה.', 'Pulling the arm across stretches the rear deltoid, the back of the rotator cuff and the back of the joint capsule. At shoulder height it loads mainly the rear deltoid; a little lower, more of the capsule.'),
      ],
      [
        t('השכמה נשארת אחורה ולמטה והחזה פונה קדימה – הכתף לא נגררת לרוחב.', 'Hold the shoulder blade back and down and keep the chest square, so the shoulder does not slide across.'),
        t('כשהשכמה נגררת קדימה סביב הצלעות, או שהגו מסתובב אחרי היד, היד זזה אבל מפרק הכתף כמעט לא, והמתיחה הולכת לאיבוד. בניסוי מבוקר, אותה מתיחה עם שכמה מקובעת הוסיפה יותר טווח של סיבוב פנימי.', 'If the shoulder blade slides forward around the ribs, or the trunk turns after the arm, the arm moves but the shoulder joint barely does, and the stretch is lost. In a randomised trial, the same stretch with the shoulder blade held still gained more internal rotation.'),
      ],
      [t('למשוך בעדינות עד שמורגשת מתיחה בגב הכתף, לא בחזיתה.', 'Pull gently until the stretch is felt at the back of the shoulder, not the front.')],
    ],
    stop: [
      t('צביטה בחזית הכתף או בחלקה העליון: להוריד את היד מעט מתחת לגובה הכתף, או להפסיק.', 'A pinch at the front or top of the shoulder: lower the arm a little below shoulder height, or stop.'),
      t('פריקה או חוסר יציבות בכתף בעבר, או כאב חד בכתף: לדלג.', 'A past dislocation or an unstable shoulder, or sharp shoulder pain: skip it.'),
    ],
  },
  {
    id: 'sleeper-modified', n: 2, code: 'S', kind: 'stretch', sec: 30, grade: 'A−', visual: 'single', optIn: true,
    name: t('מתיחת סליפר מותאמת', 'Modified sleeper stretch'),
    aliases: [t('שכיבה על הצד', 'Side-lying shoulder stretch')],
    side: t('היד שעל הרצפה', 'The arm on the floor'),
    stretched: ['rear-delts'], target: 'shoulder-post',
    dose: t('30 שנ׳, צד דומיננטי בלבד, בלי כאב', '30 s, dominant side only, pain-free'),
    setup: t('לשכב על הצד שנמתח, בגלגול של 20–30° לאחור (זה ה״מותאם״), הברכיים כפופות ליציבות.', 'Lie on the side being stretched, rolled back 20–30° (the "modified" part), knees bent for balance.'),
    steps: [
      [
        t('הזרוע התחתונה קדימה בגובה הכתף, המרפק כפוף ל־90° והאמה מצביעה לתקרה.', 'The bottom arm forward at shoulder height, the elbow bent to 90°, the forearm pointing at the ceiling.'),
        t('השכיבה על הכתף מקבעת את השכמה בין הגוף לרצפה, כך שהסיבוב קורה במפרק הכתף ומותח את הקפסולה ואת השרוול המסובב מאחור. הגלגול לאחור מוריד עומס מחזית הכתף.', 'Lying on the shoulder pins the shoulder blade between the body and the floor, so the turn happens in the shoulder joint and stretches the back of the capsule and rotator cuff. Rolling back takes load off the front of the shoulder.'),
      ],
      [
        t('ביד העליונה לאחוז מעל שורש כף היד ולהוריד את האמה לאט לכיוון הרצפה, עדין מאוד.', 'With the top hand just above the wrist, ease the forearm toward the floor, very gently.'),
        t('בלי כאב: צביטה בחזית הכתף פירושה לעצור. זו מתיחה שלא מתאימה לכל כתף.', 'Pain-free only: a pinch at the front of the shoulder means stop. This stretch does not suit every shoulder.'),
      ],
      [
        t('הגוף לא מתגלגל והכתף לא מתרוממת מהרצפה בזמן שהאמה יורדת.', 'The body does not roll and the shoulder does not lift off the floor as the forearm goes down.'),
        t('כשהגוף מתגלגל קדימה או אחורה, השכמה משתחררת והאמה יורדת בלי שמפרק הכתף מסתובב.', 'If the body rolls either way, the shoulder blade comes free and the forearm drops without the shoulder joint turning.'),
      ],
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
    setup: t('לעמוד עם הצד לקיר, האמה על הקיר והמרפק מתחת לגובה הכתף (45–60° מהגוף).', 'Stand side-on to a wall, the forearm on the wall, the elbow below shoulder height (45–60° from the body).'),
    steps: [
      [
        t('להחזיק את השכמה אחורה ולמטה, ולסובב את החזה לאט הרחק מהקיר עד שמורגשת מתיחה בחזה.', 'Set the shoulder blade back and down, then slowly turn the chest away from the wall until it pulls.'),
        t('בזווית נמוכה המתיחה נופלת בעיקר על החלק העליון של החזה ועל הכתף הקדמית. החלק האמצעי של החזה נמתח רק עם הזרוע בגובה הכתף, ושם העומס עובר לחזית מפרק הכתף – עומס שהיד הדומיננטית בטניס לא צריכה.', 'At this low angle the stretch lands mainly on the upper chest and the front deltoid. The middle chest needs the arm at shoulder height, which loads the front of the shoulder joint, a load the dominant tennis arm does not need.'),
      ],
      [
        t('ראש הכתף לא נדחף קדימה, והצלעות נשארות למטה – בלי לקשת את הגב.', 'The front of the shoulder does not push forward, and the ribs stay down; do not arch the back.'),
        t('כשראש הכתף בורח קדימה, המתיחה עוברת מהשריר לחזית המפרק. קשת בגב מזיזה את הגו במקום לפתוח את הכתף.', 'When the top of the arm bone pushes forward, the stretch moves from the muscle to the front of the joint. Arching the back moves the trunk instead of opening the shoulder.'),
      ],
    ],
    stop: [
      t('חוסר יציבות בחזית הכתף, או נימול שיורד ליד: להפסיק.', 'An unstable front of the shoulder, or tingling down the hand: stop.'),
      t('לא ביד הדומיננטית בגובה כתף או למעלה.', 'Never at shoulder height or above on the dominant arm.'),
    ],
    substitution: t('קיר במקום משקוף.', 'A wall instead of a door frame.'),
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'kneeling-lat-bench', n: 4, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת גב רחב בכריעה על הרצפה', 'Kneeling lat stretch on the floor'),
    aliases: [t('מתיחת גב רחב', 'Lat stretch')],
    stretched: ['lats', 'triceps'],
    dose: t('30–45 שנ׳, שתי הידיים', '30–45 s, both arms'),
    setup: t('לכרוע על הרצפה, הידיים ישרות קדימה על הרצפה ברוחב הכתפיים.', 'Kneel on the floor, both arms straight ahead on the floor, shoulder-width apart.'),
    steps: [
      [
        t('לדחוף את האגן אחורה לכיוון העקבים, כשכפות הידיים נשארות במקום.', 'Push the hips back toward the heels while the hands stay where they are.'),
        t('הגב הרחב נמתח מהאגן ומהגב התחתון עד הזרוע. כשהזרועות מעל הראש והאגן מתרחק מהידיים הקבועות, השריר נמתח משני קצותיו.', 'The lat runs from the pelvis and low back to the upper arm. With the arms overhead and the pelvis moving away from the fixed hands, it is stretched from both ends.'),
      ],
      [
        t('להשקיע את החזה לכיוון הרצפה בין הידיים, הזרועות ישרות ליד האוזניים.', 'Let the chest sink toward the floor between the arms, the arms straight beside the ears.'),
        t('שקיעת החזה מעבירה את הכתפיים מעבר לקו הראש; עיגול הגב העליון במקום זה רק מכופף את עמוד השדרה. כדי להדגיש צד אחד – ללכת עם שתי הידיים לצד השני.', 'The chest sinking takes the shoulders past overhead; rounding the upper back instead only bends the spine. To favour one side, walk both hands toward the other side.'),
      ],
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
    setup: t('כריעה על ברך אחת על משטח רך (מזרן או בגד מקופל), כף הרגל הקדמית על הרצפה והגו זקוף.', 'Kneel on one knee on something soft (a mat or a folded sweatshirt), the front foot flat, the trunk upright.'),
    steps: [
      [
        t('להטות את האגן אחורה (עצם הזנב למטה) ולכווץ את הישבן של הרגל האחורית.', 'Tuck the pelvis (tailbone down) and squeeze the glute of the back leg.'),
        t('מכופפי הירך יוצאים מהאגן ומהגב התחתון. בלי ההטיה האגן נוטה קדימה, הגב התחתון מתקשת והירך כמעט לא נפתחת – והמתיחה נעלמת. בניסוי, אותה מתיחה עם הטיית אגן אחורה הורידה את ההתנגדות של מכופפי הירך יותר מהגרסה הרגילה.', 'The hip flexors start on the pelvis and the low back. Without the tuck the pelvis tips forward, the low back arches and the hip barely opens, so the stretch disappears. In a trial, the tucked version lowered hip-flexor resistance more than the usual one.'),
      ],
      [
        t('לזוז קדימה רק כמה שהאגן נשאר מוטה; אפשר להרים את היד של אותו צד ולהטות את הגו לצד השני.', 'Shift forward only as far as the tuck holds; the same-side arm can reach up and over to the other side.'),
        t('כשהאגן מתחיל לנטות קדימה, הטווח כבר בא מהגב ולא מהירך. ההטיה לצד השני מאריכה את מכופף הירך העמוק (פסואס), שנאחז בחוליות הגב התחתון.', 'Once the pelvis starts to tip forward, the range is coming from the back, not the hip. Leaning to the other side lengthens the deep hip flexor (psoas), which attaches to the low-back vertebrae.'),
      ],
      [t('PNF: 5 שנ׳ לגרור את הברך האחורית קדימה לתוך הרצפה, בלי תזוזה; לשחרר, לנשוף ולזוז קצת קדימה.', 'PNF: 5 s pulling the back knee forward into the floor, no movement; relax, breathe out, shift further.')],
    ],
    stop: [
      t('כאב בברך על המשטח: להוסיף ריפוד או להפסיק.', 'Knee pain on the pad: add padding, or stop.'),
      t('כאב בגב התחתון: האגן נטה קדימה – להטות אותו שוב אחורה ולזוז מעט אחורה.', 'Low-back pain: the pelvis has tipped forward; tuck it again and shift back a little.'),
    ],
    breathing: BREATHE,
  },
  {
    id: 'couch-stretch', n: 6, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת ירך קדמית בקיר', 'Wall quad and hip-flexor stretch'),
    aliases: [t('מתיחת ספה', 'Couch stretch')],
    side: t('הרגל שליד הקיר', 'The leg against the wall'),
    stretched: ['quads', 'hip-flexors'], target: 'hip-flexors',
    dose: t('30–45 שנ׳ לכל צד', '30–45 s per side'),
    setup: t('הברך האחורית על משטח רך ליד הקיר והשוק לאורך הקיר. כף הרגל הקדמית על הרצפה, הידיים על הברך הקדמית.', 'Back knee on something soft near the wall, the shin up the wall; the front foot flat, the hands on the front knee.'),
    steps: [
      [
        t('להטות את האגן אחורה ולכווץ את הישבן של הרגל שליד הקיר.', 'Tuck the pelvis and squeeze the glute of the leg against the wall.'),
        t('הברך הכפופה מאוד כבר מותחת את הירך הקדמית מלמטה. אם האגן נוטה קדימה והגב מתקשת, הקצה העליון של השריר משתחרר והמתיחה עוברת לגב התחתון.', 'The deeply bent knee already stretches the rectus femoris from below. If the pelvis tips forward and the back arches, its upper end goes slack and the stretch moves to the low back.'),
      ],
      [
        t('להזדקף לאט, רק כמה שהאגן נשאר מוטה.', 'Come upright slowly, only as far as the tuck holds.'),
        t('ההזדקפות פותחת את הירך של הרגל האחורית. לעצור כשהאגן מתחיל לנטות קדימה: גו נוטה קדימה עם אגן מוטה אחורה עדיף על גו זקוף עם גב מקושת.', 'Coming upright opens the hip of the back leg. Stop where the pelvis starts to tip forward: a forward-leaning trunk with a tucked pelvis beats an upright trunk with an arched back.'),
      ],
    ],
    stop: [t('כאב בפיקת הברך או בברך בכיפוף העמוק: להרחיק את הברך מהקיר, או להפסיק.', 'Kneecap or knee pain in the deep bend: move the knee away from the wall, or stop.')],
    substitution: t('הקיר משמש במקום ספה.', 'The wall stands in for a couch.'),
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'supine-hamstring', n: 7, code: 'P', kind: 'stretch', sec: 30, grade: 'B', visual: 'single', pnf: true,
    name: t('מתיחת ירך אחורית בשכיבה', 'Supine hamstring stretch'),
    aliases: [t('מתיחת שרירי הירך האחוריים', 'Hamstring stretch'), t('מתיחה עם רצועה', 'Strap hamstring stretch')],
    side: t('הרגל המורמת', 'The raised leg'),
    stretched: ['hamstrings'], target: 'hamstrings',
    dose: t('30 שנ׳ לכל צד, או 2 מחזורי PNF', '30 s per side, or 2 PNF cycles'),
    setup: t('לשכב על הגב, הרגל השנייה ישרה על הרצפה. להרים רגל אחת ולשלב את שתי הידיים מאחורי הירך שלה.', 'Lie on the back, the other leg straight on the floor. Raise one leg and clasp both hands behind its thigh.'),
    steps: [
      [
        t('ליישר את הברך כמעט עד הסוף, עד שמורגשת מתיחה בגב הירך. כף הרגל רפויה.', 'Straighten the knee almost fully until the back of the thigh pulls. Keep the foot relaxed.'),
        t('הירך האחורית עוברת גם על מפרק הירך וגם על הברך, ולכן יישור הברך הוא שמותח אותה כאן. כף רגל רפויה (בלי למשוך את האצבעות) משאירה את המתיחה בשריר ולא בעצב.', 'The hamstrings cross both the hip and the knee, so straightening the knee is what stretches them here. A relaxed foot (toes not pulled back) keeps the stretch in the muscle rather than the nerve.'),
      ],
      [
        t('הרגל שעל הרצפה ישרה והאגן נשאר על הרצפה – הישבן של הרגל המורמת לא מתרומם.', 'The other leg stays straight and the pelvis stays down: the buttock of the raised leg does not lift.'),
        t('כשהאגן מתגלגל אחורה, הכיפוף בא מהאגן ומהגב ולא ממפרק הירך, והירך האחורית מתארכת פחות. בניסוי, מתיחה עם אגן מוטה קדימה שיפרה את הגמישות, ועם אגן מוטה אחורה לא.', 'When the pelvis curls back, the bend comes from the pelvis and the back instead of the hip, and the hamstrings lengthen less. In a trial, stretching with the pelvis tilted forward improved flexibility; with it tilted back, it did not.'),
      ],
      [t('PNF: 5 שנ׳ ללחוץ בעדינות את גב הירך לתוך הידיים; לשחרר, לנשוף ולקרב את הרגל קצת.', 'PNF: 5 s pressing the thigh gently down into the hands; relax, breathe out, draw the leg closer.')],
    ],
    stop: [
      t('עקצוץ או צריבה לאורך הרגל: לכופף את הברך, לשחרר את כף הרגל ולהקל.', 'Tingling or burning down the leg: bend the knee, relax the foot and ease off.'),
      t('קרע טרי בשריר: לחכות עד שמתירים.', 'A recent muscle tear: wait until cleared.'),
    ],
    substitution: t('הידיים מאחורי הירך במקום רצועה או מגבת.', 'Hands behind the thigh instead of a strap or a towel.'),
    breathing: BREATHE,
  },
  {
    id: 'figure-4', n: 8, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת ״ארבע״ בשכיבה', 'Supine figure-4 stretch'),
    aliases: [t('מתיחת הישבן', 'Glute stretch')],
    side: t('הרגל המוצלבת, שהקרסול שלה על הברך השנייה', 'The crossed leg (its ankle on the other knee)'),
    stretched: ['glutes'], target: 'hip-rotators',
    dose: t('30 שנ׳ לכל צד (45 בניידות)', '30 s per side (45 s in the mobility session)'),
    setup: t('לשכב על הגב, ברכיים כפופות. להניח קרסול אחד על הירך הנגדית ממש מעל הברך, כף הרגל כפופה (אצבעות לכיוון השוק).', 'Lie on the back, knees bent. Rest one ankle on the opposite thigh just above the knee, the foot flexed (toes toward the shin).'),
    steps: [
      [
        t('לשלב ידיים מאחורי הירך התחתונה ולמשוך אותה לכיוון החזה.', 'Clasp the hands behind the bottom thigh and draw it toward the chest.'),
        t('המשיכה מכופפת את הירך של הרגל המוצלבת מעבר ל־90°, ושם הכיפוף יחד עם הסיבוב החוצה מותח את מסובבי הירך העמוקים (פיריפורמיס) ואת הישבן. העומק בא מהמשיכה, לא מדחיפת הברך החוצה.', 'The pull bends the crossed hip past 90°; there, flexion plus the outward turn stretches the deep hip rotators (piriformis) and the glute. The depth comes from drawing closer, not from pushing the knee out.'),
      ],
      [
        t('עצם הזנב ושני צדי האגן נשארים על הרצפה.', 'Keep the tailbone and both sides of the pelvis on the floor.'),
        t('כשהאגן מתגלגל או מתרומם, הכיפוף בא מהגב התחתון ולא מהירך, והמתיחה בישבן נחלשת.', 'If the pelvis rolls or lifts, the bend comes from the low back instead of the hip and the glute stretch fades.'),
      ],
    ],
    stop: [
      t('כאב בברך: להשאיר את כף הרגל כפופה ולהקל.', 'Knee pain: keep the foot flexed and ease off.'),
      t('צביטה בחזית הירך: להפסיק.', 'A pinch at the front of the hip: stop.'),
    ],
  },
  {
    id: 'calf-wall-straight', n: 9, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת תאומים בקיר, ברך ישרה', 'Wall gastrocnemius stretch, straight knee'),
    aliases: [t('מתיחת שוק בקיר, ברך ישרה', 'Wall calf stretch, straight knee')],
    side: t('הרגל האחורית', 'The back leg'),
    stretched: ['calves'], target: 'gastrocnemius',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('הידיים על הקיר. הרגל האחורית ישרה ורחוקה, העקב על הרצפה וכף הרגל מכוונת ישר אל הקיר.', 'Hands on the wall. The back leg straight and well back, the heel down, the foot pointing straight at the wall.'),
    steps: [
      [
        t('להעביר את האגן לכיוון הקיר בקו ישר מהעקב עד הראש, הברך האחורית ישרה.', 'Move the hips toward the wall in one line from heel to head, the back knee straight.'),
        t('התאומים עוברים מעל הברך, ולכן רק ברך ישרה מותחת אותם. כיפוף באגן במקום תנועה של כל הקו מוריד את הכיפוף מהקרסול.', 'The gastrocnemius crosses the knee, so only a straight knee stretches it. Bending at the hips instead of moving the whole line takes the bend out of the ankle.'),
      ],
      [t('העקב נשאר על הרצפה, וקשת כף הרגל לא קורסת פנימה.', 'Keep the heel down and do not let the arch roll in.')],
    ],
    stop: [
      t('כאב בעקב, במקום שבו גיד אכילס נצמד לעצם: לא להעמיק.', 'Pain at the heel where the Achilles attaches: do not go deeper.'),
      t('קרע טרי בשוק: לדלג.', 'A recent calf tear: skip it.'),
    ],
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'calf-wall-bent', n: 10, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת סולאוס בקיר, ברך כפופה', 'Wall soleus stretch, bent knee'),
    aliases: [t('מתיחת שוק בקיר, ברך כפופה', 'Wall calf stretch, bent knee')],
    side: t('הרגל האחורית', 'The back leg'),
    stretched: ['calves'], target: 'soleus',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('כמו המתיחה הקודמת, אבל כף הרגל האחורית קרובה יותר והעקב נשאר על הרצפה.', 'As in the previous stretch, but with the back foot closer in and the heel staying down.'),
    steps: [
      [
        t('לכופף את הברך האחורית קדימה, מעל האצבעות, בלי להרים את העקב.', 'Bend the back knee forward over the toes without lifting the heel.'),
        t('כבר כ־20° של כיפוף בברך משחררים את התאומים, והמתיחה עוברת לסולאוס – השריר העמוק בשוק שלא עובר מעל הברך – ולגיד אכילס.', 'About 20° of knee bend already slackens the gastrocnemius, so the stretch moves to the soleus, the deeper calf muscle that does not cross the knee, and to the Achilles.'),
      ],
      [t('לעצור לפני שהעקב מתרומם, והקשת לא קורסת פנימה.', 'Stop before the heel lifts, and do not let the arch roll in.')],
    ],
    stop: [t('כאב בעקב או בגיד אכילס: לא להעמיק.', 'Pain at the heel or the Achilles: do not go deeper.')],
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'wrist-flexor', n: 11, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת כופפי שורש כף היד', 'Wrist-flexor stretch'),
    side: t('היד הנמתחת', 'The stretched arm'),
    stretched: ['forearms'], target: 'wrist-flexors',
    dose: t('30 שנ׳ לכל צד', '30 s per side'),
    setup: t('היד ישרה קדימה בגובה הכתף, כף היד כלפי מעלה.', 'The arm straight ahead at shoulder height, palm up.'),
    steps: [
      [
        t('להוריד את כף היד כלפי מטה, וביד השנייה למשוך את האצבעות בעדינות לאחור, לכיוון הגוף.', 'Let the hand drop toward the floor; with the other hand draw the fingers gently back toward the body.'),
        t('כופפי שורש כף היד והאצבעות יוצאים מהמרפק הפנימי. מרפק ישר, כף יד כלפי מעלה ומשיכה של האצבעות עצמן (לא רק של כף היד) מותחים אותם לכל האורך.', 'The wrist and finger flexors start at the inner elbow. A straight elbow, the palm turned up and a pull on the fingers themselves (not just the palm) stretch them along their whole length.'),
      ],
      [t('המרפק ישר והכתף רפויה. המתיחה מורגשת לאורך צד כף היד של האמה, לא בתוך שורש היד.', 'Elbow straight, shoulder relaxed; feel it along the palm side of the forearm, not in the wrist joint.')],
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
    setup: t('היד ישרה קדימה בגובה הכתף, כף היד כלפי מטה ואגרוף רפוי.', 'The arm straight ahead at shoulder height, palm down, a soft fist.'),
    steps: [
      [
        t('ביד השנייה לכופף את שורש כף היד כלפי מטה ומעט לכיוון הזרת.', 'With the other hand, bend the wrist down and slightly toward the little finger.'),
        t('הפושט הרדיאלי הקצר (ECRB), הגיד של מרפק הטניס, יוצא מהמרפק החיצוני. מרפק ישר, כף יד כלפי מטה וכיפוף לכיוון הזרת הם התנוחה שמותחת אותו הכי הרבה.', 'The short radial wrist extensor (ECRB), the tendon of tennis elbow, starts at the outer elbow. A straight elbow, the palm down and the bend toward the little finger are the position that stretches it most.'),
      ],
      [t('המרפק ישר והכתף רפויה. המתיחה מורגשת בגב האמה, לכיוון המרפק החיצוני.', 'Elbow straight, shoulder relaxed; feel it on the back of the forearm, toward the outer elbow.')],
    ],
    stop: [
      t('כאב חד בצד החיצוני או הפנימי של המרפק: ללחוץ בעדינות בלבד.', 'Sharp pain on the outer or inner side of the elbow: only press gently.'),
      t('כאב או גיד שקופץ בצד הזרתי של שורש היד: לוותר על הכיפוף לכיוון הזרת וללחוץ בעדינות.', 'Pain or a snapping tendon on the little-finger side of the wrist: drop the bend toward the little finger and press gently.'),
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
      [
        t('להחליק יד אחת מתחת לגוף, כף היד כלפי מעלה, והכתף יורדת לרצפה. האגן נשאר מעל הברכיים.', 'Slide one arm under the body palm up, the shoulder toward the floor; the hips stay over the knees.'),
        t('הגב התחתון מסתובב מעט מאוד. כשהאגן נשאר מעל הברכיים, הסיבוב קורה בגב העליון; כשהאגן נסחף הצידה, התנועה בורחת לאגן.', 'The low back rotates very little. With the hips kept over the knees the turn happens in the upper back; if the hips drift sideways, the movement escapes to the pelvis.'),
      ],
      [
        t('לפתוח את היד לתקרה כשהחזה מסתובב איתה, ולעקוב אחרי היד עם העיניים.', 'Open the arm toward the ceiling with the chest turning with it, following the hand with the eyes.'),
        t('אם רק היד זזה, התנועה קורית בכתף ולא בגב העליון. החזה שמסתובב, כשהמבט מוביל, הוא הסיבוב עצמו.', 'If only the arm moves, the motion happens at the shoulder, not the upper back. The chest turning, led by the eyes, is the rotation.'),
      ],
      [t('לנוע לאט ולנשוף בסוף הטווח.', 'Move slowly and breathe out at the end of the range.')],
    ],
    stop: [
      t('כאב בשורש כף היד או בברך: להישען על אגרוף או לשים כרית.', 'Wrist or knee pain: lean on a fist or use a cushion.'),
      t('כאב חד בגב: להפסיק.', 'Sharp back pain: stop.'),
    ],
  },
  {
    id: 'hip-90-90', n: 14, code: 'M', kind: 'mobility', sec: 60, grade: 'C', visual: 'strip',
    name: t('90/90 לירכיים: מעברים והרמות', '90/90 hip switches and lift-offs'),
    aliases: [t('תשעים תשעים', '90 90')],
    stretched: ['glutes', 'adductors'],
    dose: t('60 שנ׳: 8 מעברים ו-5 הרמות לכל צד', '60 s: 8 switches and 5 lift-offs per side'),
    setup: t('לשבת זקוף על שתי עצמות הישיבה, שתי הברכיים כפופות ל־90°: רגל אחת לפנים ואחת לצד, כפות הרגליים רחוקות זו מזו.', 'Sit tall on both sit bones, both knees bent to 90°: one leg in front, one to the side, the feet well apart.'),
    steps: [
      [
        t('לעבור צד בהפיכת שתי הברכיים לצד השני, הגו זקוף והידיים באוויר אם אפשר.', 'Switch sides by turning both knees over to the other side, trunk tall, hands off the floor if possible.'),
        t('במעבר הירך הקדמית מסתובבת פנימה והאחורית החוצה. בלי ידיים ועם גו זקוף, הסיבוב קורה בירכיים עצמן ולא בהישענות של הגו לאחור.', 'In the switch the front hip turns in and the back hip turns out. With the hands off and the trunk tall, the rotation happens in the hips themselves, not in leaning the trunk back.'),
      ],
      [
        t('הרמה: להרים את כף הרגל האחורית כמה סנטימטרים, כשהברך נשארת על הרצפה.', 'Lift-off: raise the back foot a few centimetres while the knee stays on the floor.'),
        t('זה סיבוב פנימי פעיל של הירך האחורית בקצה הטווח. אם הברך מתרוממת או שהגו נוטה הצידה, ההרמה כבר לא באה מהירך.', 'This is active internal rotation of the back hip at the end of its range. If the knee lifts or the trunk tips sideways, the lift no longer comes from the hip.'),
      ],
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
    setup: t('עמידה רחבה מאוד, כפות הרגליים מעט החוצה. משקל גוף בלבד.', 'A very wide stance, the feet turned slightly out. Bodyweight only.'),
    steps: [
      [
        t('לשבת לאחור לתוך ירך אחת, העקב על הרצפה והברך מעל האצבעות; הרגל השנייה ישרה, אצבעות למעלה.', 'Sit back into one hip, that heel down and the knee over the toes; the other leg straight, toes up.'),
        t('הרגל הישרה, בפיסוק, מותחת את המקרבים בירך הפנימית, והרגל המתכופפת עוברת טווח מלא בירך, בברך ובקרסול. ברך שקורסת פנימה או עקב שמתרומם מקצרים את הטווח.', 'The straight leg, out to the side, stretches the inner-thigh adductors while the bending leg works through its full hip, knee and ankle range. A knee caving in or a heel lifting cuts that range short.'),
      ],
      [t('החזה מורם והגב ארוך. לעצור 2 שניות למטה ולחזור לעמידה בדחיפה מהעקב.', 'Chest up, back long. Pause 2 s at the bottom and push back up through the heel.')],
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
    steps: [
      [t('בקצב שאפשר לדבר בו. להחליף תרגיל בכל רמז.', 'An easy, conversational pace. Change the drill at each cue.')],
      [t('צעדי צד: ברכיים כפופות, הרגליים לא נפגשות. קריוקה: האגן מסתובב והכתפיים נשארות ישרות.', 'Side shuffle: knees bent, the feet never meet. Carioca: the hips turn while the shoulders stay square.')],
    ],
    stop: [t('אין מגבלה מיוחדת. כאב חד: להפסיק.', 'No specific limit. Sharp pain: stop.')],
  },
  {
    id: 'raise-easy', n: 17, code: 'D', kind: 'drill', sec: 60, grade: 'C', visual: 'text',
    name: t('חימום קל: צעידה או ריצה קלה במקום', 'Easy raise: marching or an easy jog on the spot'),
    aliases: [t('חימום קל: אופניים, חבל או הליכה', 'Easy raise: bike, rope or walking')],
    dose: t('60 שנ׳', '60 s'),
    setup: t('לעמוד במקום פנוי.', 'Stand in a clear space.'),
    steps: [[t('לצעוד או לרוץ קל במקום, עם הרמת ברכיים והנעת ידיים, עד שהנשימה מעט מואצת והגוף חם.', 'March or jog on the spot with knee lifts and arm swings until warm and breathing a little faster.')]],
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
    setup: t('לעמוד עם הצד לקיר ויד אחת עליו, ולהניף את הרגל הרחוקה מהקיר.', 'Stand side-on to a wall with one hand on it; swing the leg farther from the wall.'),
    steps: [
      [
        t('הנפות מבוקרות קדימה ואחורה, רגל רפויה וברך רכה, שגדלות לאורך הסט. בלי קפיצה בסוף הטווח.', 'Controlled swings forward and back, leg loose, knee soft, growing over the set; no bounce at the end.'),
        t('ההנפה קדימה מותחת את הירך האחורית, וההנפה אחורה את מכופפי הירך. טווח שגדל בהדרגה מכין אותם לטווחים של המגרש.', 'The forward swing stretches the hamstrings and the back swing the hip flexors. A range that grows step by step prepares them for the ranges used on court.'),
      ],
      [
        t('הגו זקוף ושקט: הגב לא מתעגל בהנפה קדימה ולא מתקשת בהנפה אחורה.', 'Trunk tall and still: the back does not round on the forward swing or arch on the back swing.'),
        t('כשהגב והאגן זזים עם הרגל, הטווח בא מהם ולא מהירך.', 'When the back and pelvis move with the leg, the range comes from them, not from the hip.'),
      ],
    ],
    stop: [t('קרע טרי בירך האחורית או במפשעה: להקטין את הטווח.', 'A recent hamstring or groin strain: use a smaller range.')],
    substitution: t('יד על הקיר במקום גדר.', 'A hand on a wall instead of a fence.'),
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'leg-swing-frontal', n: 19, code: 'D', kind: 'drill', sec: 20, grade: 'B', visual: 'arrow',
    name: t('הנפות רגל לצדדים', 'Side-to-side leg swings'),
    side: t('הרגל המתנדנדת', 'The swinging leg'),
    stretched: ['adductors', 'abductors'],
    dose: t('20 שנ׳ לכל צד', '20 s per side'),
    setup: t('לעמוד מול הקיר עם שתי הידיים עליו.', 'Face a wall with both hands on it.'),
    steps: [
      [
        t('הנפות מבוקרות לצד ובחזרה לפני רגל העמידה, שגדלות לאורך הסט. בלי קפיצה בסוף הטווח.', 'Controlled swings out and back across in front of the standing leg, growing over the set; no bounce.'),
        t('ההנפה החוצה מותחת את המקרבים בירך הפנימית, וההנפה פנימה את המרחיקים בצד הירך.', 'The outward swing stretches the inner-thigh adductors; the swing across stretches the abductors at the side of the hip.'),
      ],
      [
        t('האגן ישר ופונה לקיר, והאצבעות של הרגל המתנדנדת מכוונות לקיר.', 'The pelvis level and square to the wall, the toes of the swinging leg pointing at the wall.'),
        t('כשהאגן מתרומם או מסתובב, הטווח בא ממנו ולא מהירך. אצבעות שמסתובבות החוצה הופכות את ההנפה לתנועה קדימה.', 'If the pelvis hikes or turns, the range comes from it, not from the hip. Toes turning out make it a forward swing.'),
      ],
    ],
    stop: [t('קרע טרי במפשעה: להקטין את הטווח.', 'A recent groin strain: use a smaller range.')],
    substitution: t('ידיים על הקיר במקום גדר.', 'Hands on a wall instead of a fence.'),
    equipmentNote: t('קיר', 'A wall'),
  },
  {
    id: 'lunge-rotation', n: 20, code: 'D', kind: 'drill', sec: 40, grade: 'B', visual: 'strip',
    name: t('לאנג׳ בהליכה עם סיבוב גו', 'Walking lunge with rotation'),
    aliases: [t('מכרע הליכה', 'Walking lunge')],
    stretched: ['hip-flexors', 'obliques'],
    dose: t('40 שנ׳ (כ-5 לכל צד, לסירוגין)', '40 s (about 5 per side, alternating)'),
    setup: t('מקום פנוי של כמה צעדים.', 'A clear space of a few steps.'),
    steps: [
      [
        t('צעד ארוך קדימה, ולסובב את החזה לכיוון הרגל הקדמית כשהאגן נשאר פונה קדימה.', 'A long step forward, then turn the chest toward the front leg while the pelvis keeps facing forward.'),
        t('אגן שנשאר ישר משאיר את הסיבוב בגב העליון. בצעד ארוך הירך של הרגל האחורית נפתחת, ומכופפי הירך שלה נמתחים בתנועה.', 'A pelvis that stays square keeps the rotation in the upper back. In a long step the hip of the back leg opens, stretching its hip flexors on the move.'),
      ],
      [t('הברך הקדמית נשארת מעל אמצע כף הרגל, גם כשהגו מסתובב.', 'Keep the front knee over the middle of the foot, also while the trunk turns.')],
    ],
    stop: [t('כאב בברך בלאנג׳: להקטין את העומק.', 'Knee pain when lunging: reduce the depth.')],
  },
  {
    id: 'arm-circles', n: 21, code: 'D', kind: 'drill', sec: 30, grade: 'C', visual: 'arrow',
    name: t('סיבובי ידיים והנפות ידיים חוצות', 'Arm circles and cross-body swings'),
    stretched: ['front-delts', 'side-delts', 'rear-delts'],
    dose: t('30 שנ׳', '30 s'),
    setup: t('לעמוד זקוף.', 'Stand tall.'),
    steps: [
      [t('סיבובים קטנים שגדלים, בשני הכיוונים, ואחר כך הנפות רפויות לרוחב החזה.', 'Small circles that grow, in both directions, then relaxed swings across the chest.')],
      [
        t('בסיבובים הגדולים השכמות זזות עם הידיים, והצלעות נשארות למטה – בלי לקשת את הגב.', 'In the big circles let the shoulder blades move with the arms; keep the ribs down, no arching.'),
        t('הידיים עולות מעל הראש בעזרת סיבוב של השכמות. קשת בגב נותנת תחושה של טווח בלי שהכתף זזה.', 'The arms get overhead with help from the shoulder blades turning; an arched back fakes the range without the shoulder moving.'),
      ],
    ],
    stop: [t('כאב בכתף מעל הראש: להישאר מתחת לגובה הכתף.', 'Shoulder pain overhead: stay below shoulder height.')],
  },
  {
    id: 'worlds-greatest', n: 22, code: 'D', kind: 'drill', sec: 30, grade: 'C', visual: 'strip', alt: true,
    name: t('״המתיחה הגדולה בעולם״', 'World’s greatest stretch'),
    side: t('הרגל הקדמית', 'The front leg'),
    stretched: ['hip-flexors', 'adductors', 'upper-back'],
    dose: t('3 חזרות לכל צד', '3 reps per side'),
    setup: t('לאנג׳ עמוק, הרגל האחורית ישרה והישבן שלה מכווץ, שתי הידיים על הרצפה מצד הפנים של כף הרגל הקדמית.', 'A deep lunge, the back leg straight with its glute squeezed, both hands on the floor inside the front foot.'),
    steps: [
      [
        t('להוריד את המרפק שבצד הרגל הקדמית לכיוון קשת כף הרגל, מצד הפנים.', 'Drop the front-side elbow toward the instep, on the inside of the foot.'),
        t('הרגל האחורית הישרה עם ישבן מכווץ מותחת את מכופפי הירך שלה; המרפק שיורד פותח את הירך הקדמית ואת המקרבים.', 'The straight back leg with its glute squeezed stretches its hip flexors; the dropping elbow opens the front hip and the adductors.'),
      ],
      [t('לסובב את אותה יד לתקרה, החזה מסתובב איתה והעיניים עוקבות. האגן נשאר נמוך.', 'Turn that arm up to the ceiling, the chest turning with it and the eyes following; the hips stay low.')],
      [t('להחזיר את היד לרצפה, להעביר את האגן אחורה וליישר את הרגל הקדמית, אצבעות למעלה.', 'Hand back to the floor, shift the hips back and straighten the front leg, toes up.')],
    ],
    stop: [t('כאב בברך או בגב: לדלג.', 'Knee or back pain: skip it.')],
  },
  {
    id: 'inchworm', n: 23, code: 'D', kind: 'drill', sec: 30, grade: 'C', visual: 'strip', alt: true,
    name: t('הליכת תולעת', 'Inchworm'),
    stretched: ['hamstrings', 'calves'],
    dose: t('3 חזרות', '3 reps'),
    setup: t('לעמוד זקוף, רגליים צמודות.', 'Stand tall, feet together.'),
    steps: [
      [t('להתכופף מהירכיים עם ברכיים רכות, עד שהידיים על הרצפה.', 'Hinge at the hips with soft knees until the hands reach the floor.')],
      [t('ללכת עם הידיים קדימה עד קרש: הכתפיים מעל הידיים, הגוף בקו אחד והאגן לא שוקע.', 'Walk the hands out to a plank: shoulders over the hands, the body in one line, the hips not sagging.')],
      [
        t('ללכת עם הרגליים בצעדים קטנים אל הידיים, ברכיים כמעט ישרות, עד שמורגשת מתיחה בגב הירך.', 'Walk the feet in with small steps, knees almost straight, until the backs of the thighs pull.'),
        t('אגן גבוה וברכיים כמעט ישרות הם שמותחים את הירך האחורית והשוק; ברכיים כפופות מורידות את המתיחה.', 'High hips with almost straight knees are what stretch the hamstrings and calves; bent knees take the stretch away.'),
      ],
    ],
    stop: [t('כאב בשורש כף היד או בגב: לדלג.', 'Wrist or back pain: skip it.')],
  },
  {
    id: 'band-er-0', n: 24, code: 'A', kind: 'drill', sec: 25, grade: 'B', visual: 'arrow',
    name: t('סיבוב חיצוני של הכתף בלחיצה לקיר', 'Wall external rotation at the side'),
    aliases: [t('סיבוב חיצוני עם גומייה', 'Band external rotation')],
    side: t('היד העובדת', 'The working arm'),
    dose: t('25 שנ׳ לכל צד (כ-12 לחיצות)', '25 s per side (about 12 presses)'),
    setup: t('לעמוד עם הצד העובד לקיר. מרפק כפוף ל־90° וצמוד לגוף, מגבת מקופלת בין המרפק לצלעות, גב כף היד נוגע בקיר.', 'Stand with the working side to a wall, elbow bent to 90° at the side, a folded towel between the elbow and the ribs, the back of the hand on the wall.'),
    steps: [
      [
        t('ללחוץ את גב כף היד והאמה לקיר, כאילו לסובב את האמה החוצה, 2 שניות, ולשחרר לאט.', 'Press the back of the hand and forearm into the wall as if turning it out, 2 s, then release slowly.'),
        t('הלחיצה היא סיבוב חיצוני איזומטרי: היא מפעילה את השרוול המסובב מאחור (אינפרספינטוס וטרס מינור), השרירים שמסובבים את הזרוע החוצה.', 'The press is an isometric external rotation: it works the back of the rotator cuff (infraspinatus and teres minor), the muscles that turn the arm outward.'),
      ],
      [
        t('המרפק נשאר צמוד לגוף, הכתף לא עולה והגו לא מסתובב מהקיר.', 'Elbow against the body, shoulder not hiking, trunk not turning away from the wall.'),
        t('מרפק שמתרחק מהגוף הופך את הלחיצה להרחקה של הזרוע, עבודה של הכתף האמצעית. המגבת בין המרפק לצלעות שומרת על המרחק קבוע.', 'An elbow drifting away from the body turns the press into lifting the arm out, work for the side deltoid. A towel between the elbow and the ribs keeps that distance fixed.'),
      ],
    ],
    stop: [t('כאב בכתף בזמן הלחיצה: ללחוץ חלש יותר, או להפסיק.', 'Shoulder pain while pressing: press lighter, or stop.')],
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
      [
        t('לפתוח את הידיים לצדדים עד קו הכתפיים, ולקרב את השכמות זו לזו ומעט למטה, בלי להרים כתפיים.', 'Open the arms to the line of the shoulders, drawing the blades together and slightly down; no shrug.'),
        t('הפתיחה מפעילה את הכתף האחורית, וקירוב השכמות למטה מפעיל את הטרפז האמצעי והתחתון. הרמת כתפיים מעבירה את העבודה לטרפז העליון.', 'Opening the arms works the rear deltoids; drawing the blades together and down works the middle and lower trapezius. A shrug hands the work to the upper trapezius.'),
      ],
      [
        t('עצירה קצרה בסוף כל חזרה, הצלעות למטה, וחזרה מבוקרת.', 'A brief squeeze at the end of each rep, ribs down, then a controlled return.'),
        t('בלי התנגדות, העצירה בסוף היא העבודה. קשת בגב נותנת לידיים להגיע אחורה בלי השכמות.', 'With no resistance, the squeeze at the end is the work. Arching the back lets the arms go back without the shoulder blades.'),
      ],
    ],
    stop: [t('אין מגבלה מיוחדת.', 'No specific limit.')],
    substitution: t('בלי גומייה: משקל הידיים בלבד, עם עצירה קצרה בסוף כל חזרה.', 'Without a band: the weight of the arms only, with a brief squeeze at the end of each rep.'),
  },
  {
    id: 'single-leg-balance', n: 26, code: 'A', kind: 'drill', sec: 15, grade: 'A', visual: 'single',
    name: t('שיווי משקל על רגל אחת', 'Single-leg balance'),
    side: t('הרגל שעומדים עליה', 'The standing leg'),
    stretched: [],
    dose: t('15 שנ׳ לכל צד', '15 s per side'),
    setup: t('לעמוד על רגל אחת, ברך רכה.', 'Stand on one leg with a soft knee.'),
    steps: [
      [
        t('המשקל על כל כף הרגל והאגן ישר – הירך של הרגל המורמת לא צונחת.', 'The weight over the whole foot and the pelvis level: the hip of the lifted leg does not drop.'),
        t('שיווי המשקל נשמר בקרסול ובירך של רגל העמידה. אגן שצונח לצד הרגל המורמת אומר שהמרחיקים בירך של רגל העמידה מוותרים.', 'Balance is held at the ankle and the hip of the standing leg. A pelvis dropping toward the lifted leg means the abductors of the standing hip are giving way.'),
      ],
      [t('מבט קדימה לנקודה קבועה. אפשר להתקדם לעיניים עצומות או להסבת ראש.', 'Eyes on a fixed point ahead. Progress with eyes closed or a head turn.')],
    ],
    stop: [t('אין מגבלה מיוחדת. להישאר ליד קיר אם יש חשש לאבד שיווי משקל.', 'No specific limit. Stay near a wall if balance is a worry.')],
  },
  {
    id: 'pogo', n: 27, code: 'A', kind: 'drill', sec: 25, grade: 'B', visual: 'text',
    name: t('ניתורי פוגו', 'Pogo hops'),
    dose: t('25 שנ׳ (2 × 10)', '25 s (2 × 10)'),
    setup: t('לעמוד זקוף, רגליים ברוחב הירכיים.', 'Stand tall, feet hip-width apart.'),
    steps: [
      [
        t('ניתורים קטנים על כריות כפות הרגליים: קרסוליים נוקשים ומגע קצר מאוד עם הרצפה.', 'Small hops on the balls of the feet: stiff ankles and very short ground contacts.'),
        t('ההקפצה באה מהקרסול ומגיד אכילס, שעובדים כמו קפיץ. ככל שהקרסול נוקשה יותר והמגע קצר יותר, הקפיץ עובד טוב יותר.', 'The bounce comes from the ankle and the Achilles working as a spring; the stiffer the ankle and the shorter the contact, the better the spring works.'),
      ],
      [
        t('הברכיים כמעט ישרות, והעקבים כמעט לא נוגעים ברצפה.', 'Knees almost straight, the heels barely touching the floor.'),
        t('ברכיים שמתכופפות הופכות את התרגיל לקפיצה מהירך הקדמית ומאריכות את המגע.', 'Bending knees turn it into a jump from the thighs and lengthen the contact.'),
      ],
    ],
    stop: [t('כאב בגיד אכילס, בשוק או בברך: לדלג.', 'Achilles, calf or knee pain: skip it.')],
  },
  {
    id: 'split-step-sprint', n: 28, code: 'A', kind: 'drill', sec: 40, grade: 'B', visual: 'text',
    name: t('ספליט-סטפ וזינוק קצר', 'Split step and short reactive sprint'),
    dose: t('40 שנ׳ (4–6 חזרות)', '40 s (4–6 reps)'),
    setup: t('על המגרש, עם מקום לזנק 3–5 מטרים.', 'On court, with 3–5 m to sprint.'),
    steps: [
      [
        t('ספליט-סטפ ברגע ה״חבטה״: ניתור קטן, נחיתה על כריות הרגליים מעט רחב מהכתפיים, ברכיים כפופות.', 'Split step at the imagined hit: hop, land on the balls of the feet a bit wider than the shoulders, knees bent.'),
        t('הנחיתה הרכה והרחבה טוענת את הרגליים לצעד הראשון. במחקר על טניסאים, ספליט-סטפ קיצר את הזמן להגיע למטרה בתגובה לכיוון.', 'The soft, wide landing loads the legs for the first step. In a study of tennis players, a split step shortened the time to reach a target in a choice-reaction task.'),
      ],
      [t('לבחור צד בנחיתה ולזנק 3–5 מטרים: כף הרגל הקרובה נפתחת לכיוון. לחזור בהליכה.', 'Pick the side as you land and sprint 3–5 m, the near foot turning that way first. Walk back.')],
    ],
    stop: [t('כאב בכל אחת מהרגליים: לדלג.', 'Any pain in a leg: skip it.')],
  },
  {
    id: 'lateral-bound', n: 29, code: 'A', kind: 'drill', sec: 20, grade: 'B', visual: 'text',
    name: t('ניתורים לצדדים', 'Lateral bounds'),
    dose: t('20 שנ׳ (3 לכל צד)', '20 s (3 per side)'),
    setup: t('לעמוד זקוף, רגליים ברוחב הירכיים.', 'Stand tall, feet hip-width apart.'),
    steps: [
      [
        t('לדחוף מרגל אחת הצידה ולנחות על הרגל השנייה.', 'Push off one leg sideways and land on the other.'),
        t('הדחיפה הצידה היא התנועה של היציאה לכדור רחב.', 'The sideways push is the movement of going out to a wide ball.'),
      ],
      [
        t('לנחות רך, הברך מעל אמצע כף הרגל והאגן אחורה, ולהחזיק את הנחיתה שנייה.', 'Land softly, the knee over the middle of the foot and the hips back, and hold the landing for 1 s.'),
        t('העצירה בנחיתה מאמנת את הקרסול והברך לבלום כוח מהצד. ברך שקורסת פנימה – לקצר את המרחק.', 'Holding the landing trains the ankle and knee to absorb a sideways force. A knee caving in means: shorten the distance.'),
      ],
    ],
    stop: [t('קרסול לא יציב בלי עבודת שיווי משקל קודם: לדלג.', 'An unstable ankle with no balance work yet: skip it.')],
  },
  {
    id: 'shadow-strokes', n: 30, code: 'A', kind: 'drill', sec: 40, grade: 'B', visual: 'text',
    name: t('חבטות והגשות צל, בלי כדור', 'Shadow strokes and serves'),
    dose: t('40 שנ׳', '40 s'),
    setup: t('עם המחבט או בלעדיו.', 'With the racket or without it.'),
    steps: [
      [t('פורהנד, בקהנד והגשה, מ־50% עד 90% מהמהירות.', 'Forehand, backhand and serve, from 50% to 90% speed.')],
      [
        t('כל חבטה עם סיבוב מלא של האגן והכתפיים וסיום מלא, וספליט-סטפ בין החבטות.', 'Each stroke with a full hip and shoulder turn and a full follow-through; a split step between strokes.'),
        t('התבנית המלאה במהירות עולה מכינה את אותם שרירים, באותו סדר, שהמשחק יפעיל.', 'The full pattern at rising speed readies the same muscles, in the same order, that the match will use.'),
      ],
    ],
    stop: [t('כאב בכתף בהגשה: להקטין את המהירות או לדלג.', 'Shoulder pain on the serve: slow down or skip it.')],
  },
  /*
   * 31–34 (3.1.0, docs/v31-research/stretch-40.md §5): the regions of the weekly whole-body session
   * that had no fitting static stretch: the neck, all three heads of the triceps, the lower back in
   * rotation, and the adductors as a static hold (the Cossack squat is a bodyweight drill).
   */
  {
    id: 'neck-side', n: 31, code: 'S', kind: 'stretch', sec: 30, grade: 'C', visual: 'single',
    name: t('מתיחת טרפז עליון', 'Upper-trapezius stretch'),
    aliases: [t('מתיחת צוואר לצד', 'Side neck stretch')],
    side: t('הצד שנמתח (הכתף שנשארת למטה)', 'The stretched side (the shoulder kept down)'),
    stretched: ['traps'],
    dose: t('30–60 שנ׳ לכל צד', '30–60 s per side'),
    setup: t('לעמוד או לשבת זקוף. היד של הצד הנמתח תלויה למטה והכתף רחוקה מהאוזן.', 'Stand or sit tall. The arm on the stretched side hangs down, the shoulder away from the ear.'),
    steps: [
      [
        t('להטות את הראש לאט לצד השני, האוזן לכיוון הכתף, כשהכתף של הצד הנמתח נשארת למטה.', 'Slowly tilt the head to the other side, ear toward the shoulder, keeping the stretched-side shoulder down.'),
        t('הטרפז העליון מחבר את הראש לכתף. הכתף שנשארת למטה היא הקצה הקבוע; אם היא עולה עם הראש, המתיחה נעלמת.', 'The upper trapezius joins the head to the shoulder. The shoulder held down is the fixed end; if it rises with the head, the stretch is gone.'),
      ],
      [
        t('להוריד מעט את הסנטר לכיוון החזה, בלי לסובב את הראש.', 'Bring the chin slightly toward the chest, without turning the head.'),
        t('הטיה לצד יחד עם כיפוף קל קדימה היא התנוחה שהאריכה את הטרפז העליון במדידות אולטרסאונד. אין צורך לסובב את הראש.', 'A side tilt plus a slight forward bend is the position that lengthened the upper trapezius in ultrasound measurements. Turning the head is not needed.'),
      ],
      [
        t('להניח את היד השנייה על הראש ולתת למשקל שלה להוסיף מעט, בלי למשוך.', 'Rest the other hand on the head and let its weight add a little, without pulling.'),
        t('הצוואר רגיש: משקל היד מספיק.', 'The neck is sensitive: the weight of the hand is enough.'),
      ],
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
    setup: t('לעמוד זקוף. להרים יד אחת מעל הראש ולכופף את המרפק עד הסוף, כף היד יורדת אל בין השכמות והמרפק מצביע לתקרה.', 'Stand tall. Raise one arm overhead and bend the elbow fully, the hand dropping between the shoulder blades and the elbow pointing at the ceiling.'),
    steps: [
      [
        t('ביד השנייה לדחוף את המרפק בעדינות לאחור ולכיוון הראש.', 'With the other hand, ease the elbow back and toward the head.'),
        t('הראש הצדדי והראש הפנימי עוברים רק על המרפק ונמתחים מהכיפוף המלא. הראש הארוך עובר גם על הכתף, ולכן צריך גם את היד מעל הראש. בדרך נמתח גם הגב הרחב.', 'The lateral and medial heads cross only the elbow and are stretched by the full bend; the long head also crosses the shoulder, so it needs the arm overhead as well. The lat is stretched along the way.'),
      ],
      [
        t('הצלעות נשארות למטה, בלי לקשת את הגב.', 'Keep the ribs down; do not arch the back.'),
        t('קשת בגב מזיזה את הזרוע לאחור בלי שהכתף מתכופפת יותר, והמתיחה יורדת מהראש הארוך.', 'Arching the back moves the arm back without more shoulder bend, taking the stretch off the long head.'),
      ],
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
    setup: t('לשבת זקוף על עצמות הישיבה, כפות הרגליים צמודות והברכיים פתוחות לצדדים. אם הגב מתעגל – לשבת על בגד מקופל.', 'Sit tall on the sit bones, the soles together and the knees open to the sides. If the back rounds, sit on a folded sweatshirt.'),
    steps: [
      [
        t('להחזיק את כפות הרגליים ולקרב את העקבים לגוף כמה שנוח.', 'Hold the feet and draw the heels in as far as is comfortable.'),
        t('הברכיים שנפתחות לצדדים מותחות את המקרבים. עקבים קרובים מרכזים את המתיחה ליד המפשעה; עקבים רחוקים יותר מיישרים מעט את הברך ומושכים אותה לאורך הירך הפנימית.', 'The knees opening to the sides stretch the adductors. Heels close in keep the stretch near the groin; heels farther out straighten the knee a little and draw it along the inner thigh.'),
      ],
      [
        t('להישען קדימה מהירכיים עם גב ארוך, המרפקים לוחצים בעדינות על הירכיים הפנימיות.', 'Lean forward from the hips with a long back, the elbows pressing gently on the inner thighs.'),
        t('ההטיה מהירכיים מוסיפה כיפוף בירך, ואיתו נמתח גם החלק האחורי של המקרב הגדול. עיגול הגב מכופף את עמוד השדרה ולא את הירך.', 'Hinging at the hips adds hip flexion, which also stretches the back part of the adductor magnus; rounding the back bends the spine, not the hip.'),
      ],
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
    setup: t('לשכב על הגב, ברכיים כפופות וצמודות, כפות הרגליים על הרצפה. יד אחת פרושה לצד בגובה הכתף.', 'Lie on the back, knees bent and together, feet on the floor. One arm out to the side at shoulder height.'),
    steps: [
      [
        t('להוריד את שתי הברכיים יחד לאט לצד השני, ולעצור לפני שהכתף של היד הפרושה מתרוממת.', 'Lower both knees together slowly to the other side, stopping before the outstretched shoulder lifts.'),
        t('האגן מסתובב והחזה נשאר על הרצפה, כך שהסיבוב מותח את הגב התחתון, את צד הגוף ואת הישבן של הרגל העליונה. הברכיים לא חייבות להגיע לרצפה.', 'The pelvis turns while the chest stays down, so the twist stretches the low back, the side of the trunk and the glute of the top leg. The knees need not reach the floor.'),
      ],
      [
        t('הכתף של היד הפרושה נשארת על הרצפה. היד השנייה יכולה לנוח על הברך העליונה, בלי לדחוף.', 'Keep the shoulder of the outstretched arm down; the other hand can rest on the top knee, not pushing.'),
        t('כשהכתף נשארת למטה, הסיבוב לא בורח לכתף.', 'With that shoulder down, the twist does not escape into the shoulder.'),
      ],
      [t('לנשום לאט ולתת לברכיים לשקוע עם כל נשיפה.', 'Breathe slowly and let the knees sink with each breath out.')],
    ],
    stop: [
      t('כאב שמקרין לרגל, עקצוץ או נימול: להפסיק.', 'Pain spreading into the leg, tingling or numbness: stop.'),
      t('כאב חד בגב התחתון: להקטין את הטווח או להפסיק.', 'Sharp low-back pain: reduce the range, or stop.'),
    ],
  },
]

/** The same cue the machine shows in a PNF hold (its first sentence is the push line). */
const PNF_CUES: Record<string, ReturnType<typeof PNF_CUE>> = {
  'half-kneeling-hip-flexor': PNF_CUE('לגרור בעדינות את הברך האחורית קדימה לתוך הרצפה, כרבע מהכוח, בלי תזוזה. אחר כך שחרור, נשיפה, הטיית אגן אחורה והעמקה קלה.', 'Pull the back knee gently forward into the floor, about a quarter of your strength, without moving. Then relax, breathe out, tuck the pelvis again and go a little deeper.'),
  'supine-hamstring': PNF_CUE('לחיצה עדינה של גב הירך לתוך הידיים, כאילו להוריד את הרגל לרצפה, כרבע מהכוח. אחר כך שחרור, נשיפה וקירוב הרגל קצת.', 'Press the back of the thigh gently into the hands, as if lowering the leg to the floor, about a quarter of your strength. Then relax, breathe out and draw the leg a little closer.'),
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
