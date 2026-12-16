import { defineStrings } from '@/i18n'

/**
 * v3 Settings › Training, the anatomy rows (V3-SPEC §10.3 row 31): the volume switch with its change
 * sheet (§8.4, §17 decision 27) and the reasoning-splits toggle (§17 decision 26). Hebrew: impersonal,
 * gender-neutral (D14), "האפליקציה" as the subject, verbal nouns on actions.
 */
export const anatomyStrings = defineStrings({
  en: {
    volume: 'Count volume from the work map',
    volumeHelp: 'Sets per muscle by the work map: level 3 a full set, level 2 half a set',
    changes: 'What changes',
    changesCount: (changes: string, exercises: string) => `${changes} changes in ${exercises} exercises`,
    splits: 'Show reasoning-only splits',
    splitsHelp: 'Differences inside a muscle not measured yet, drawn hatched',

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
    volumeHelp: 'הסטים לשריר לפי מפת העבודה: רמה 3 כסט מלא, רמה 2 כחצי סט',
    changes: 'מה משתנה',
    changesCount: (changes: string, exercises: string) => `${changes} שינויים ב‑${exercises} תרגילים`,
    splits: 'הצגת פיצולים משוערים',
    splitsHelp: 'הבדלים בתוך שריר שעוד לא נמדדו, בקווקו',

    sheetTitle: 'ספירת נפח לפי מפת העבודה',
    sheetHelp:
      'השרירים האלה עוברים רשימה בנפח השבועי כשהמתג פועל. גם שבועות קודמים נספרים מחדש באותה דרך. ראשי נספר כסט מלא, משני כחצי סט.',
    roles: { primary: 'ראשי', secondary: 'משני', none: 'לא נספר' },
    roleChange: (from: string, to: string) => `${from}, ולפי מפת העבודה ${to}`,
    turnOn: 'הפעלה',
    turnOff: 'כיבוי',
    isOn: 'פועל.',
  },
  fr: {
    volume: 'Compter le volume selon la carte d’effort',
    volumeHelp: 'Séries par muscle selon la carte d’effort : le niveau 3 compte une série entière, le niveau 2 une demi-série',
    changes: 'Ce qui change',
    changesCount: (changes: string, exercises: string) =>
      `${changes} changement${Number(changes) < 2 ? '' : 's'} dans ${exercises} exercice${Number(exercises) < 2 ? '' : 's'}`,
    splits: 'Afficher les subdivisions hypothétiques',
    splitsHelp: 'Différences au sein d’un muscle, pas encore mesurées, représentées en hachures',

    sheetTitle: 'Volume selon la carte d’effort',
    sheetHelp:
      'Ces muscles changent de rôle dans le volume hebdomadaire une fois l’option activée. Les semaines passées sont recalculées de la même façon. Un muscle principal compte pour une série entière, un muscle secondaire pour une demi-série.',
    roles: { primary: 'Principal', secondary: 'Secondaire', none: 'Non compté' },
    roleChange: (from: string, to: string) => `${from}, selon la carte d’effort : ${to}`,
    turnOn: 'Activer',
    turnOff: 'Désactiver',
    isOn: 'Option activée.',
  },
})
