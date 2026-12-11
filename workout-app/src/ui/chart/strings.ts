import { defineStrings } from '@/i18n'

/** Strings owned by the chart components (accessible names, honesty notes). */
export const chartStrings = defineStrings({
  en: {
    keyboardHint: 'Use the left and right arrow keys to move between points.',
    date: 'Date',
    value: 'Value',
    pr: 'PR',
    prLong: 'Personal record',
    lowConfidence: 'estimate from 11–12 reps',
    onePoint: 'Log one more session to draw a line.',
    twoPoints: 'Two sessions so far. The trend firms up with a few more.',
    axisFrom: (v: string) => `Axis starts at ${v}, not 0.`,
    noData: 'Nothing logged in this range yet.',
  },
  he: {
    keyboardHint: 'מעבר בין הנקודות בעזרת החצים ימינה ושמאלה.',
    date: 'תאריך',
    value: 'ערך',
    pr: 'שיא',
    prLong: 'שיא אישי',
    lowConfidence: 'הערכה מסט של \u206611–12\u2069 חזרות',
    onePoint: 'עוד אימון אחד ויופיע כאן קו.',
    twoPoints: 'שני אימונים עד עכשיו. המגמה תתבהר אחרי עוד כמה.',
    axisFrom: (v: string) => `הציר מתחיל ב־${v}, לא ב־0.`,
    noData: 'עוד לא נרשם כלום בטווח הזה.',
  },
})
