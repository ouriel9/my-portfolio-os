import { defineStrings } from '@/i18n'

/**
 * v3 Settings › Training, the anatomy rows (V3-SPEC §10.3 row 31): the volume switch with its change
 * sheet (§8.4, §17 decision 27) and the reasoning-splits toggle (§17 decision 26). Hebrew: impersonal,
 * gender-neutral (D14), "האפליקציה" as the subject, verbal nouns on actions.
 */
export const anatomyStrings = defineStrings({
  en: {
    volume: 'Count volume from the work map',
    volumeHelp:
      'Weekly sets count the muscles each exercise works most, by the work map: level 3 is a full set, level 2 half a set. Off keeps the lists used until now.',
    changes: 'What changes',
    changesCount: (changes: string, exercises: string) => `${changes} changes in ${exercises} exercises`,
    splits: 'Show reasoning-only splits',
    splitsHelp:
      'Differences inside a muscle that only reasoning supports, with no measurement yet, are drawn hatched. Off draws those muscles evenly.',

    sheetTitle: 'Counting volume from the work map',
    sheetHelp:
      'These muscles change lists in weekly volume when this is on. Past weeks are counted again the same way. Primary is a full set, secondary half a set.',
    roles: { primary: 'Primary', secondary: 'Secondary', none: 'Not counted' },
    /** For screen readers; on screen the two roles sit either side of an arrow. */
    roleChange: (from: string, to: string) => `${from}, with the work map ${to}`,
    turnOn: 'Turn on',
    turnOff: 'Turn off',
    isOn: 'On.',
  },
  he: {
    volume: 'ספירת נפח לפי מפת העבודה',
    volumeHelp:
      'הסטים השבועיים נספרים לפי השרירים שכל תרגיל מפעיל יותר מכול במפת העבודה: רמה 3 נספרת כסט מלא, רמה 2 כחצי סט. כבוי: הרשימות שהיו עד היום.',
    changes: 'מה משתנה',
    changesCount: (changes: string, exercises: string) => `${changes} שינויים ב-${exercises} תרגילים`,
    splits: 'הצגת פיצולים משוערים',
    splitsHelp:
      'הבדלים בתוך שריר שנשענים על היגיון בלבד, בלי מדידה עדיין, מוצגים בקווקו. כבוי: השרירים האלה מוצגים אחידים.',

    sheetTitle: 'ספירת נפח לפי מפת העבודה',
    sheetHelp:
      'השרירים האלה עוברים רשימה בנפח השבועי כשהמתג פועל. גם שבועות קודמים נספרים מחדש באותה דרך. ראשי נספר כסט מלא, משני כחצי סט.',
    roles: { primary: 'ראשי', secondary: 'משני', none: 'לא נספר' },
    roleChange: (from: string, to: string) => `${from}, ולפי מפת העבודה ${to}`,
    turnOn: 'הפעלה',
    turnOff: 'כיבוי',
    isOn: 'פועל.',
  },
})
