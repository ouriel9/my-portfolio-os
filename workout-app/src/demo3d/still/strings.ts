import type { ArrowDir, LevelAt } from '@/core/types'
import { defineStrings } from '@/i18n'

/** An LTR isolate, so "170°" keeps its order inside a Hebrew sentence. */
const iso = (s: string) => `⁦${s}⁩`

/** French "de" + a part named with its article: "du genou", "de la hanche", "de l’épaule", "des orteils". */
const deFr = (p: string) =>
  p.startsWith('le ') ? `du ${p.slice(3)}` : p.startsWith('les ') ? `des ${p.slice(4)}` : /^(la |l’)/.test(p) ? `de ${p}` : /^[aeéèêiouh]/i.test(p) ? `d’${p}` : `de ${p}`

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
  fr: {
    still: 'image de la démo',
    noClip: 'Pas de démo 3D pour cet exercice.',
    failed: 'Impossible de charger l’image.',
    retry: 'Réessayer',
    level: {
      pulley: 'Poulie',
      shoulder: 'Épaules',
      hip: 'Hanches',
    },
    describe: {
      angle: (part: string, deg: number) => `angle ${deFr(part)} : ${deg}°`,
      level: {
        pulley: 'ligne à hauteur de la poulie',
        shoulder: 'ligne à hauteur des épaules',
        hip: 'ligne à hauteur des hanches',
      },
      arrow: (dir: string, part: string) => `flèche ${dir} au niveau ${deFr(part)}`,
      marked: (parts: string) => `repères : ${parts}`,
      dir: {
        up: 'vers le haut',
        down: 'vers le bas',
        forward: 'vers l’avant',
        back: 'vers l’arrière',
        in: 'vers l’intérieur',
        out: 'vers l’extérieur',
      },
      /** The side follows the last noun and agrees with it: "la main droite", "l’arrière de la cuisse gauche", "les orteils droits". */
      sided: (side: 'l' | 'r', part: string) => {
        const fem = /(?:épaule|main|hanche|cheville|cuisse|paume)$/.test(part)
        const word = side === 'l' ? 'gauche' : fem ? 'droite' : 'droit'
        return `${part} ${word}${part.startsWith('les ') ? 's' : ''}`
      },
      part: {
        pelvis: 'le bassin',
        lumbar: 'le bas du dos',
        thorax: 'le buste',
        neckBase: 'la base du cou',
        headPivot: 'la tête',
        Shoulder: 'l’épaule',
        Elbow: 'le coude',
        Wrist: 'le poignet',
        Grip: 'la main',
        Hip: 'la hanche',
        Knee: 'le genou',
        Ankle: 'la cheville',
        Heel: 'le talon',
        Toe: 'les orteils',
        sitBones: 'les ischions',
        sacrum: 'le sacrum',
        lowerBack: 'le bas du dos',
        upperBack: 'le haut du dos',
        chest: 'la poitrine',
        sternum: 'le sternum',
        belly: 'le ventre',
        hipFront: 'l’avant des hanches',
        headBack: 'l’arrière de la tête',
        Palm: 'la paume',
        Sole: 'la plante du pied',
        Ball: 'l’avant du pied',
        ShinFront: 'le tibia',
        CalfBack: 'le mollet',
        KneeFront: 'l’avant du genou',
        ThighFront: 'l’avant de la cuisse',
        UpperThigh: 'le haut de la cuisse',
        ThighBack: 'l’arrière de la cuisse',
        UpperArmBack: 'l’arrière du bras',
        ElbowBack: 'l’arrière du coude',
        ForearmBack: 'l’arrière de l’avant-bras',
        other: 'un point marqué',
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
