import { defineStrings } from '@/i18n'

/**
 * 3.2 (requests §0, §2, §6, §17): the weekly plan screen, the day sheet, the Today list and the
 * Library's own rows. Hebrew is gender-neutral (D14): verbal nouns and infinitives, no second
 * person. A hyphen between a Hebrew prefix and a number is U+2011.
 */
export const planStrings = defineStrings({
  en: {
    /* ── The weekly plan screen ── */
    title: 'Weekly plan',
    thisWeek: 'This week',
    nextWeek: 'Next week',
    prevWeekLabel: 'Previous week',
    nextWeekLabel: 'Next week',
    rest: 'Rest',
    /** A date planned apart from its weekday. */
    changedMark: 'This date only',
    lifting: 'Strength workouts',
    /** A day with nothing planned in the rotation: not a rest day (the next workout still waits). */
    nothingPlanned: 'Nothing planned',
    liftingDaysNote: 'Tap a day to add, order or remove what is planned on it.',
    /** Accessible name of a day row: "Monday, 21 Dec: Tennis, Workout B". */
    dayRow: (day: string, what: string) => `${day}: ${what}`,

    /* ── The day sheet ── */
    scopeLabel: 'What the change applies to',
    scopeWeekly: (weekday: string) => `Every ${weekday}`,
    scopeDate: (date: string) => `Only ${date}`,
    add: 'Add',
    moveUp: 'Move up',
    moveDown: 'Move down',
    remove: 'Remove',
    /** A weekly item this date leaves out. */
    skipped: 'Skipped this date',
    restore: 'Bring back',
    resetDate: 'Back to the weekly plan',
    emptyDay: 'Nothing planned. A rest day.',
    emptyDayRotation: 'Nothing planned. The next workout still waits on Today.',
    pickTitle: 'Add to the day',
    pickLifting: 'Strength workout',
    pickActivity: 'Activity',
    pickStretch: 'Stretching',
    pickLiftingNote: 'A day has one strength workout: picking another replaces it.',
    done: 'Done',
    live: 'Now',

    /* ── Today ── */
    alsoToday: 'Also today',
    start: 'Start',
    log: 'Log',
    resume: 'Resume',
    startNow: 'Start now',
    /** The primary action of a planned activity: "Log tennis". */
    logNamed: (name: string) => `Log ${name.toLowerCase()}`,
    startNamed: (name: string) => `Start ${name.toLowerCase()}`,
    plannedToday: 'Planned for today',
    allDoneTitle: 'All done for today',
    allDoneBody: 'Everything planned for today is done.',
    editToday: 'Edit today',
    weekPlan: 'Weekly plan',
    /** Before the start, next to the typical length. `{time}` is a clock time. */
    endsAround: 'done around {time}',
    /** During the workout, in the top line. */
    endsEstimate: 'est. finish {time}',
    /** The same where the line is tight. */
    endsShort: 'ends {time}',
    endsEstimateLabel: (time: string) => `Estimated finish ${time}`,

    /* ── Library ── */
    libraryTitle: 'Library',
    myProgram: 'My program',
    chooseProgram: 'Choose a program',
    stretching: 'Stretching & mobility',
    routines: (n: number) => (n === 1 ? '1 routine' : `${n} routines`),
    tools: 'Tools',
    toolsHelp: 'Plates, 1RM, warm-up',
    /** The weekly plan row: "4 strength days · 3 activities a week" / "Rotation · 2 activities a week". */
    planFixed: (n: number) => (n === 1 ? '1 strength day' : `${n} strength days`),
    planRotation: 'Rotation',
    planMore: (n: number) => (n === 1 ? '1 activity a week' : `${n} activities a week`),
    planEmpty: 'Nothing planned yet',
    /** A routine on no day of the weekly plan. */
    notInPlan: 'Not in the weekly plan yet',
    allPrograms: 'All programs',
  },
  he: {
    title: 'לוח שבועי',
    thisWeek: 'השבוע',
    nextWeek: 'השבוע הבא',
    prevWeekLabel: 'השבוע הקודם',
    nextWeekLabel: 'השבוע הבא',
    rest: 'מנוחה',
    changedMark: 'רק בתאריך הזה',
    lifting: 'אימוני כוח',
    nothingPlanned: 'לא מתוכנן כלום',
    liftingDaysNote: 'נגיעה ביום מוסיפה, מסדרת או מסירה את מה שמתוכנן בו.',
    dayRow: (day: string, what: string) => `${day}: ${what}`,

    scopeLabel: 'על מה חל השינוי',
    /** `weekday` is the full name ("יום רביעי"). */
    scopeWeekly: (weekday: string) => `כל ${weekday}`,
    scopeDate: (date: string) => `רק ב‑${date}`,
    add: 'הוספה',
    moveUp: 'הזזה למעלה',
    moveDown: 'הזזה למטה',
    remove: 'הסרה',
    skipped: 'דילוג בתאריך הזה',
    restore: 'החזרה',
    resetDate: 'חזרה ללוח הקבוע',
    emptyDay: 'לא מתוכנן כלום. יום מנוחה.',
    emptyDayRotation: 'לא מתוכנן כלום. האימון הבא עדיין מחכה במסך היום.',
    pickTitle: 'הוספה ליום',
    pickLifting: 'אימון כוח',
    pickActivity: 'פעילות',
    pickStretch: 'מתיחות',
    pickLiftingNote: 'ביום יש אימון כוח אחד: בחירה באחר מחליפה אותו.',
    done: 'בוצע',
    live: 'עכשיו',

    alsoToday: 'עוד היום',
    start: 'התחלה',
    log: 'רישום',
    resume: 'המשך',
    startNow: 'התחלה עכשיו',
    logNamed: (name: string) => `רישום ${name}`,
    startNamed: (name: string) => `התחלת ${name}`,
    plannedToday: 'מתוכנן להיום',
    allDoneTitle: 'הכול בוצע להיום',
    allDoneBody: 'כל מה שתוכנן להיום בוצע.',
    editToday: 'עריכת היום',
    weekPlan: 'לוח שבועי',
    endsAround: 'סיום בערך ב‑{time}',
    endsEstimate: 'סיום משוער {time}',
    endsShort: 'סיום {time}',
    endsEstimateLabel: (time: string) => `סיום משוער ${time}`,

    libraryTitle: 'ספרייה',
    myProgram: 'התוכנית שלי',
    chooseProgram: 'בחירת תוכנית',
    stretching: 'מתיחות וניידות',
    routines: (n: number) => (n === 1 ? 'שגרה אחת' : `${n} שגרות`),
    tools: 'כלים',
    toolsHelp: 'פלטות, 1RM, חימום',
    planFixed: (n: number) => (n === 1 ? 'יום כוח אחד' : `${n} ימי כוח`),
    planRotation: 'סבב',
    planMore: (n: number) => (n === 1 ? 'פעילות אחת בשבוע' : `${n} פעילויות בשבוע`),
    planEmpty: 'עוד לא תוכנן כלום',
    notInPlan: 'עוד לא בלוח השבועי',
    allPrograms: 'כל התוכניות',
  },
})
