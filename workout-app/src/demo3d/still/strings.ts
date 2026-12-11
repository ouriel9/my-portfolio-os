import type { ArrowDir, LevelAt } from '@/core/types'
import { defineStrings } from '@/i18n'

/** An LTR isolate, so "170°" keeps its order inside a Hebrew sentence. */
const iso = (s: string) => `⁦${s}⁩`

/**
 * Strings of the pose stills (accessible names and descriptions, fallbacks, level-line labels).
 * Body-part names are the lifter's own left / right. English puts the side on the limb ("back of
 * the left thigh"); Hebrew names are all in construct form, so the side word and the ב prefix
 * attach to them ("ביד שמאל", "בגב ירך שמאל"): no adjective phrases ("ירך אחורית שמאל").
 */
export const stillStrings = defineStrings({
  en: {
    /** Default accessible name: "<exercise> — demo still". */
    still: 'demo still',
    noClip: 'No 3D demo for this exercise.',
    failed: 'The picture could not load.',
    retry: 'Try again',
    level: {
      pulley: 'Pulley',
      shoulder: 'Shoulders',
      hip: 'Hips',
    } satisfies Record<LevelAt, string>,
    /** The overlay read out (aria-describedby). */
    describe: {
      angle: (part: string, deg: number) => `${part} angle ${iso(`${deg}°`)}`,
      level: {
        pulley: 'line at pulley height',
        shoulder: 'line at shoulder height',
        hip: 'line at hip height',
      } satisfies Record<LevelAt, string>,
      arrow: (dir: string, part: string) => `arrow ${dir} at the ${part}`,
      marked: (parts: string) => `marked: ${parts}`,
      dir: {
        up: 'up',
        down: 'down',
        forward: 'forward',
        back: 'back',
        in: 'in',
        out: 'out',
      } satisfies Record<ArrowDir, string>,
      /** The side goes on the limb: "left knee", "back of the left thigh", "ball of the left foot". */
      sided: (side: 'l' | 'r', part: string) => {
        const word = side === 'l' ? 'left' : 'right'
        return /\bof the /.test(part) ? part.replace(/\bof the /, `of the ${word} `) : `${word} ${part}`
      },
      part: {
        pelvis: 'pelvis',
        lumbar: 'lower back',
        thorax: 'torso',
        neckBase: 'base of the neck',
        headPivot: 'head',
        Shoulder: 'shoulder',
        Elbow: 'elbow',
        Wrist: 'wrist',
        Grip: 'hand',
        Hip: 'hip',
        Knee: 'knee',
        Ankle: 'ankle',
        Heel: 'heel',
        Toe: 'toes',
        sitBones: 'sit bones',
        sacrum: 'sacrum',
        lowerBack: 'lower back',
        upperBack: 'upper back',
        chest: 'chest',
        sternum: 'breastbone',
        belly: 'belly',
        hipFront: 'front of the hips',
        headBack: 'back of the head',
        Palm: 'palm',
        Sole: 'sole',
        Ball: 'ball of the foot',
        ShinFront: 'shin',
        CalfBack: 'calf',
        KneeFront: 'front of the knee',
        ThighFront: 'front of the thigh',
        UpperThigh: 'upper thigh',
        ThighBack: 'back of the thigh',
        UpperArmBack: 'back of the upper arm',
        ElbowBack: 'back of the elbow',
        ForearmBack: 'back of the forearm',
        other: 'marked point',
      },
    },
  },
  he: {
    still: 'תמונה מההדגמה',
    noClip: 'אין הדגמה בתלת־ממד לתרגיל הזה.',
    failed: 'התמונה לא נטענה.',
    retry: 'ניסיון נוסף',
    level: {
      pulley: 'פולי',
      shoulder: 'כתפיים',
      hip: 'אגן',
    },
    describe: {
      angle: (part: string, deg: number) => `זווית ${part} ${iso(`${deg}°`)}`,
      level: {
        pulley: 'קו בגובה הפולי',
        shoulder: 'קו בגובה הכתפיים',
        hip: 'קו בגובה האגן',
      },
      arrow: (dir: string, part: string) => `חץ ${dir} ב${part}`,
      marked: (parts: string) => `סימון: ${parts}`,
      dir: {
        up: 'למעלה',
        down: 'למטה',
        forward: 'קדימה',
        back: 'אחורה',
        in: 'פנימה',
        out: 'החוצה',
      },
      sided: (side: 'l' | 'r', part: string) => `${part} ${side === 'l' ? 'שמאל' : 'ימין'}`,
      part: {
        pelvis: 'אגן',
        lumbar: 'גב תחתון',
        thorax: 'גו',
        neckBase: 'בסיס הצוואר',
        headPivot: 'ראש',
        Shoulder: 'כתף',
        Elbow: 'מרפק',
        Wrist: 'שורש כף יד',
        Grip: 'יד',
        Hip: 'מפרק ירך',
        Knee: 'ברך',
        Ankle: 'קרסול',
        Heel: 'עקב',
        Toe: 'אצבעות רגל',
        sitBones: 'עצמות הישיבה',
        sacrum: 'עצם העצה',
        lowerBack: 'גב תחתון',
        upperBack: 'גב עליון',
        chest: 'חזה',
        sternum: 'עצם החזה',
        belly: 'בטן',
        hipFront: 'חזית האגן',
        headBack: 'אחורי הראש',
        Palm: 'כף יד',
        Sole: 'כף רגל',
        Ball: 'כרית כף רגל',
        ShinFront: 'שוק',
        CalfBack: 'גב שוק',
        KneeFront: 'חזית ברך',
        ThighFront: 'חזית ירך',
        UpperThigh: 'חלק עליון של ירך',
        ThighBack: 'גב ירך',
        UpperArmBack: 'גב זרוע',
        ElbowBack: 'גב מרפק',
        ForearmBack: 'גב אמה',
        other: 'נקודה מסומנת',
      },
    },
  },
})

type Describe = (typeof stillStrings)['en']['describe']

/** A joint / landmark name read out: "left elbow" / "מרפק שמאל". */
export function partName(d: Describe, name: string): string {
  const sided = /^([lr])([A-Z]\w*)$/.exec(name)
  const parts = d.part as Record<string, string>
  if (sided && parts[sided[2]]) return d.sided(sided[1] as 'l' | 'r', parts[sided[2]])
  return parts[name] ?? d.part.other
}
