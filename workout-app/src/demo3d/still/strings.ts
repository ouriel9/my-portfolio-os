import type { LevelAt } from '@/core/types'
import { defineStrings } from '@/i18n'

/** Strings of the pose stills (accessible names, fallbacks, level-line labels). */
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
  },
})
