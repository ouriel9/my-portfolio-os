import { defineStrings } from '@/i18n'

/**
 * Settings strings. Templates with `{name}` slots are filled with React nodes by
 * `fill()` (rich.tsx) so numbers still go through <Num>. Count templates are
 * functions of the counts (singular forms: "אימון אחד", "1 workout").
 */
export const settingsStrings = defineStrings({
  en: {
    title: 'Settings',

    general: 'General',
    loggingSummary: 'Workout screen, RPE, session effort',
    timerSummary: 'Default rest, alerts, notifications',
    watchSummary: 'Garmin, the watch and its controls',
    platesSummary: 'The bar and the plates you have',
    trainingSummary: 'Programs, tools, muscle maps',
    stretchSummary: 'Dominant hand, backhand, routines',
    profileSummary: 'Birth year, sex, heart rate',
    dataSummary: 'Backup, import, export, storage',
    aboutSummary: 'Version, licences, privacy',
    language: 'Language',
    units: 'Weight units',
    unitsHelp: 'The bar and plates switch to the standard set for that unit.',
    unitNames: { kg: 'Kilograms (kg)', lb: 'Pounds (lb)' },
    unitShort: { kg: 'kg', lb: 'lb' },
    theme: 'Appearance',
    themeNames: { system: 'Match the phone', dark: 'Dark', light: 'Light' },
    weekStart: 'Week starts on',
    weekDays: { sun: 'Sunday', mon: 'Monday' },
    weekAuto: 'By language',
    weekAutoHelp: 'Sunday in Hebrew, Monday in English',

    logging: 'Logging',
    rpe: 'RPE column',
    rpeHelp: 'Rate the effort of each set. Optional.',
    /* v3 (§10.1 rows 10, 15). */
    distance: 'Distance',
    distanceNames: { km: 'Kilometres (km)', mi: 'Miles (mi)' },
    distanceShort: { km: 'km', mi: 'mi' },
    treadmillSpeed: 'Treadmill speed',
    speedNames: { kmh: 'km/h', mph: 'mph' },
    speedHelp: 'The log form can switch per entry. Pace shows next to it either way.',
    sessionEffort: 'Ask how hard the workout was',
    sessionEffortHelp: 'A 0–10 question after "Finish workout", skippable. It feeds the weekly load.',
    profile: 'Profile',
    sex: 'Sex',
    sexNames: { male: 'Male', female: 'Female', unset: 'Not set' },
    birthYear: 'Birth year',
    restingHr: 'Resting heart rate',
    maxHr: 'Maximum heart rate',
    bpm: 'bpm',
    notSetProfile: 'Not set',
    profileFooter: 'Used only for calorie and heart-rate-zone estimates. Kept on this phone and in your backup files, and never sent anywhere.',
    clearValue: 'Clear',
    invalidRange: (lo: number, hi: number) => `A number from ${lo} to ${hi}.`,

    plates: 'Bar and plates',

    training: 'Training',
    programs: 'Programs',
    tools: 'Tools',
    toolsHelp: 'Plates, 1RM, warm-up',
    noProgram: 'None',

    data: 'Data',
    exportBackup: 'Export backup',
    exportBackupHelp: 'One JSON file with everything',
    importBackup: 'Import backup',
    importBackupHelp: 'Replaces the data on this device',
    importText: 'Import from text',
    importTextHelp: 'Paste a backup that was copied as text',
    exportCsv: 'Export sets as CSV',
    exportCsvHelp: 'For spreadsheets',
    storage: 'Storage on this device',
    storageProtected: 'Protected from automatic cleanup',
    storageUnprotected: 'Not protected: the browser may clear it when space runs low',
    storageUnknown: 'Storage details are not available here',
    protect: 'Protect data',
    protectFailed: 'The browser did not allow it. Installing Spotter to the home screen usually does.',
    dataFooter: 'Export a backup now and then, and keep it somewhere other than this phone.',

    deleteAll: 'Delete all data',
    deleteAllTitle: 'Delete all data?',
    deleteAllBody: 'Every workout, set, program and setting on this device will be deleted. Export a backup first if you might want them back.',
    deleteAllDone: 'All data deleted',

    // Export sheet
    exportTitle: 'Export backup',
    exportCsvTitle: 'Export sets',
    exportSummary: (sessions: number, sets: number) =>
      `${sessions === 1 ? '{sessions} workout' : '{sessions} workouts'} · ${sets === 1 ? '{sets} set' : '{sets} sets'} · {size}`,
    exportCsvSummary: (sets: number) => `${sets === 1 ? '{sets} set' : '{sets} sets'} · {size}`,
    saveFile: 'Save file',
    share: 'Share',
    copyText: 'Copy as text',
    saved: (name: string) => `Saved ${name}`,
    /** Native save screen: the file could not be written (not shown when the user backs out). */
    saveFailed: 'The file was not saved. Try again, or use Copy as text.',
    /** A copied backup goes back in through Settings › Import from text. */
    copied: 'Copied. Keep it in a note or an email; “Import from text” restores it.',
    copiedCsv: 'Copied. Paste it into a spreadsheet.',
    copyFailed: 'Copying failed. Use Save file instead.',
    shareFailed: 'Sharing failed. Use Save file instead.',
    exportFailed: 'The export did not finish. Try again.',
    /** Android app: Save file opens the system save screen. */
    nativeHint: 'Save file asks where to keep it, such as Downloads or a cloud folder.',

    // Import
    importTitle: 'Replace all data with this backup?',
    importBody: (sessions: number, sets: number, programs: number) =>
      `Backup from {date}: ${sessions === 1 ? '{sessions} workout' : '{sessions} workouts'}, ${sets === 1 ? '{sets} set' : '{sets} sets'}, ${programs === 1 ? '{programs} program' : '{programs} programs'}. Everything on this device now will be replaced.`,
    importConfirm: 'Replace all data',
    /** Sets of a workout that is not in the file (a trimmed or partial backup) are not imported. */
    importDropped: (n: number) =>
      n === 1 ? 'One set that belongs to no workout in the file will be left out.' : '{n} sets that belong to no workout in the file will be left out.',
    /** v3: finished activities in the file (only when there are any). */
    importActivities: (n: number) => (n === 1 ? 'It also holds one activity.' : 'It also holds {n} activities.'),
    /** v3 (V3-SPEC §10.1 row 16): what replace-all removes from this phone. */
    importRemovesActivities: (n: number) =>
      n === 1
        ? 'One activity on this phone is not in this backup and will be removed.'
        : '{n} activities on this phone are not in this backup and will be removed.',
    importRemovesLive: 'This includes the activity in progress.',
    importRemovesHeartRate: (n: number) =>
      n === 1 ? 'One heart-rate recording that is not in this backup will be removed too.' : '{n} heart-rate recordings that are not in this backup will be removed too.',
    importRemovesRoutines: (n: number) =>
      n === 1 ? 'One stretching routine that is not in this backup will be removed too.' : '{n} stretching routines that are not in this backup will be removed too.',
    /** v3 (V3-SPEC §4.4): what a hand-edited or merged file needed repaired. */
    importRepairs: {
      duplicateActivities: (n: number) =>
        n === 1 ? 'One activity is in the file twice; only its newest copy will be imported.' : '{n} activities are in the file more than once; only the newest copy of each will be imported.',
      clearedActivityLinks: (n: number) =>
        n === 1
          ? 'One activity was part of a workout that is not in the file; it will be imported on its own.'
          : '{n} activities were part of workouts that are not in the file; they will be imported on their own.',
      droppedHeartRate: (n: number) =>
        n === 1 ? 'One heart-rate recording belongs to nothing in the file and will be left out.' : '{n} heart-rate recordings belong to nothing in the file and will be left out.',
      clearedAfterSession: (n: number) =>
        n === 1
          ? 'One stretching session followed a workout that is not in the file; it will be imported on its own.'
          : '{n} stretching sessions followed workouts that are not in the file; they will be imported on their own.',
      droppedTennisFields: (n: number) =>
        n === 1
          ? 'The score details of one tennis match are damaged in the file; the match will be imported without them.'
          : 'The score details of {n} tennis matches are damaged in the file; they will be imported without them.',
    },
    /** The device's display settings survive a restore (only data is replaced). */
    importKeeps: 'This device keeps its language ({language}), units ({units}) and appearance.',
    /** Fresh install: nothing to keep yet. */
    importTakesDisplay: 'Language, units and appearance come from the backup.',
    importDone: 'Backup restored',
    importUndone: 'Your previous data is back',
    restoredSummary: (sessions: number, sets: number) =>
      `${sessions === 1 ? '{sessions} workout' : '{sessions} workouts'} · ${sets === 1 ? '{sets} set' : '{sets} sets'}`,
    importErrors: {
      format: 'This file is not a Spotter backup. Choose a file named {file}, or {oldFile} from Forma.',
      version: 'This backup comes from a newer version of Spotter. Update the app, then import it again.',
      damaged: 'This backup file is damaged and could not be read. Try another copy.',
      read: 'The file could not be opened. Try again.',
      write: 'The backup could not be restored. Your data was not changed.',
    },

    // Import from text (a backup kept as a note)
    importTextTitle: 'Import backup from text',
    importTextLabel: 'Backup text',
    importTextHint: 'Paste the whole backup, exactly as it was copied.',
    pasteText: 'Paste from clipboard',
    importTextConfirm: 'Import backup',
    importTextErrors: {
      format: 'This text is not a Spotter backup. Copy the whole backup again and paste it here.',
      version: 'This backup comes from a newer version of Spotter. Update the app, then import it again.',
      damaged: 'This backup text is incomplete or damaged. Copy the whole backup again.',
      read: 'The clipboard could not be read. Long-press the box and paste instead.',
      empty: 'The clipboard is empty. Copy the backup text first.',
    },

    about: 'About',
    version: 'Version',
    privacy: 'Your data is stored only on this device. No account, no tracking, works offline.',
    licences: 'Licences and credits',
    licencesHelp: 'Spotter is built with these open-source projects and Garmin’s Connect IQ SDK.',
    demosCredit: 'Exercise demos use Spotter’s own 3D mannequin.',
  },
  he: {
    title: 'הגדרות',

    general: 'כללי',
    loggingSummary: 'מסך האימון, RPE, מאמץ האימון',
    timerSummary: 'מנוחה ברירת מחדל, התראות',
    watchSummary: 'Garmin, השעון והשליטה',
    platesSummary: 'המוט והפלטות שיש בחדר הכושר',
    trainingSummary: 'תוכניות, כלים, מפות שרירים',
    stretchSummary: 'יד דומיננטית, בקהנד, שגרות',
    profileSummary: 'שנת לידה, מין, דופק',
    dataSummary: 'גיבוי, ייבוא, ייצוא, אחסון',
    aboutSummary: 'גרסה, רישיונות, פרטיות',
    language: 'שפה',
    units: 'יחידות משקל',
    unitsHelp: 'המוט והפלטות יעברו לסט הרגיל של היחידה הזו.',
    unitNames: { kg: 'קילוגרם (ק״ג)', lb: 'ליברות (ליב׳)' },
    unitShort: { kg: 'ק״ג', lb: 'ליב׳' },
    theme: 'מראה',
    themeNames: { system: 'לפי הטלפון', dark: 'כהה', light: 'בהיר' },
    weekStart: 'השבוע מתחיל ביום',
    weekDays: { sun: 'ראשון', mon: 'שני' },
    weekAuto: 'לפי השפה',
    weekAutoHelp: 'ראשון בעברית, שני באנגלית',

    logging: 'רישום',
    rpe: 'עמודת RPE',
    rpeHelp: 'דירוג המאמץ של כל סט. לא חובה.',
    distance: 'מרחק',
    distanceNames: { km: 'קילומטרים (ק״מ)', mi: 'מיילים' },
    distanceShort: { km: 'ק״מ', mi: 'מייל' },
    treadmillSpeed: 'מהירות בהליכון',
    speedNames: { kmh: 'קמ״ש', mph: 'mph' },
    speedHelp: 'בטופס הרישום אפשר להחליף לכל רישום. הקצב מוצג לצדה בכל מקרה.',
    sessionEffort: 'שאלה על קושי האימון',
    sessionEffortHelp: 'שאלה של 0–10 אחרי "סיום אימון", אפשר לדלג. נכנסת לעומס השבועי.',
    profile: 'פרופיל',
    sex: 'מין',
    sexNames: { male: 'זכר', female: 'נקבה', unset: 'לא צוין' },
    birthYear: 'שנת לידה',
    restingHr: 'דופק במנוחה',
    maxHr: 'דופק מרבי',
    bpm: 'פעימות לדקה',
    notSetProfile: 'לא הוגדר',
    profileFooter: 'משמש רק להערכת קלוריות ואזורי דופק. נשמר בטלפון הזה ובקובצי הגיבוי, ולא נשלח לשום מקום.',
    clearValue: 'ניקוי',
    invalidRange: (lo: number, hi: number) => `מספר בין ${lo} ל־${hi}.`,

    plates: 'מוט ופלטות',

    training: 'אימונים',
    programs: 'תוכניות',
    tools: 'כלים',
    toolsHelp: 'פלטות, 1RM, חימום',
    noProgram: 'אין',

    data: 'נתונים',
    exportBackup: 'ייצוא גיבוי',
    exportBackupHelp: 'קובץ JSON אחד עם כל הנתונים',
    importBackup: 'ייבוא גיבוי',
    importBackupHelp: 'מחליף את הנתונים שבמכשיר',
    importText: 'ייבוא מטקסט',
    importTextHelp: 'הדבקת גיבוי שהועתק כטקסט',
    exportCsv: 'ייצוא סטים ל‑CSV',
    exportCsvHelp: 'לגיליון אלקטרוני',
    storage: 'אחסון במכשיר',
    storageProtected: 'מוגן מפני מחיקה אוטומטית',
    storageUnprotected: 'לא מוגן: הדפדפן עלול למחוק כשנגמר המקום',
    storageUnknown: 'פרטי האחסון לא זמינים כאן',
    protect: 'הגנה על הנתונים',
    protectFailed: 'הדפדפן לא אישר. התקנת Spotter למסך הבית בדרך כלל פותרת את זה.',
    dataFooter: 'כדאי לייצא גיבוי מדי פעם ולשמור אותו מחוץ לטלפון.',

    deleteAll: 'מחיקת כל הנתונים',
    deleteAllTitle: 'מחיקת כל הנתונים?',
    deleteAllBody: 'כל האימונים, הסטים, התוכניות וההגדרות במכשיר יימחקו. כדאי לייצא גיבוי לפני כן.',
    deleteAllDone: 'כל הנתונים נמחקו',

    exportTitle: 'ייצוא גיבוי',
    exportCsvTitle: 'ייצוא סטים',
    exportSummary: (sessions: number, sets: number) =>
      `${sessions === 1 ? 'אימון אחד' : '{sessions} אימונים'} · ${sets === 1 ? 'סט אחד' : '{sets} סטים'} · {size}`,
    exportCsvSummary: (sets: number) => `${sets === 1 ? 'סט אחד' : '{sets} סטים'} · {size}`,
    saveFile: 'שמירת הקובץ',
    share: 'שיתוף',
    copyText: 'העתקה כטקסט',
    saved: (name: string) => `הקובץ נשמר: ${name}`,
    saveFailed: 'הקובץ לא נשמר. אפשר לנסות שוב או להעתיק כטקסט.',
    copied: 'הועתק. אפשר לשמור בפתק או במייל, ולשחזר דרך „ייבוא מטקסט”.',
    copiedCsv: 'הועתק. אפשר להדביק בגיליון אלקטרוני.',
    copyFailed: 'ההעתקה לא הצליחה. אפשר לשמור כקובץ.',
    shareFailed: 'השיתוף לא הצליח. אפשר לשמור כקובץ.',
    exportFailed: 'הייצוא לא הסתיים. אפשר לנסות שוב.',
    nativeHint: 'בשמירת הקובץ אפשר לבחור איפה לשמור אותו, למשל בהורדות או בתיקייה בענן.',

    importTitle: 'החלפת כל הנתונים בגיבוי?',
    importBody: (sessions: number, sets: number, programs: number) =>
      `גיבוי מ־{date}: ${sessions === 1 ? 'אימון אחד' : '{sessions} אימונים'}, ${sets === 1 ? 'סט אחד' : '{sets} סטים'}, ${programs === 1 ? 'תוכנית אחת' : '{programs} תוכניות'}. כל מה שיש עכשיו במכשיר יוחלף.`,
    importConfirm: 'החלפת כל הנתונים',
    importDropped: (n: number) => (n === 1 ? 'סט אחד שלא שייך לאף אימון בקובץ לא ייובא.' : '{n} סטים שלא שייכים לאף אימון בקובץ לא ייובאו.'),
    importActivities: (n: number) => (n === 1 ? 'בגיבוי יש גם פעילות אחת.' : 'בגיבוי יש גם {n} פעילויות.'),
    importRemovesActivities: (n: number) =>
      n === 1 ? 'בטלפון יש פעילות אחת שאינה בגיבוי הזה, והיא תימחק.' : 'בטלפון יש {n} פעילויות שאינן בגיבוי הזה, והן יימחקו.',
    importRemovesLive: 'כולל הפעילות שמתבצעת עכשיו.',
    importRemovesHeartRate: (n: number) =>
      n === 1 ? 'גם רשומת דופק אחת שאינה בגיבוי תימחק.' : 'גם {n} רשומות דופק שאינן בגיבוי יימחקו.',
    importRemovesRoutines: (n: number) =>
      n === 1 ? 'גם שגרת מתיחות אחת שאינה בגיבוי תימחק.' : 'גם {n} שגרות מתיחות שאינן בגיבוי יימחקו.',
    importRepairs: {
      duplicateActivities: (n: number) =>
        n === 1 ? 'פעילות אחת מופיעה בקובץ פעמיים; רק העותק החדש ביותר שלה ייובא.' : '{n} פעילויות מופיעות בקובץ יותר מפעם אחת; מכל אחת ייובא רק העותק החדש ביותר.',
      clearedActivityLinks: (n: number) =>
        n === 1 ? 'פעילות אחת הייתה חלק מאימון שאינו בקובץ; היא תיובא כפעילות נפרדת.' : '{n} פעילויות היו חלק מאימונים שאינם בקובץ; הן ייובאו כפעילויות נפרדות.',
      droppedHeartRate: (n: number) =>
        n === 1 ? 'רשומת דופק אחת שאינה שייכת לשום דבר בקובץ לא תיובא.' : '{n} רשומות דופק שאינן שייכות לשום דבר בקובץ לא ייובאו.',
      clearedAfterSession: (n: number) =>
        n === 1 ? 'אימון מתיחות אחד בא אחרי אימון שאינו בקובץ; הוא ייובא בפני עצמו.' : '{n} אימוני מתיחות באו אחרי אימונים שאינם בקובץ; הם ייובאו בפני עצמם.',
      droppedTennisFields: (n: number) =>
        n === 1 ? 'פרטי התוצאה של משחק טניס אחד פגומים בקובץ; המשחק ייובא בלעדיהם.' : 'פרטי התוצאה של {n} משחקי טניס פגומים בקובץ; הם ייובאו בלעדיהם.',
    },
    importKeeps: 'השפה ({language}), היחידות ({units}) והמראה של המכשיר הזה לא ישתנו.',
    importTakesDisplay: 'השפה, יחידות המשקל והמראה יילקחו מהגיבוי.',
    importDone: 'הגיבוי שוחזר',
    importUndone: 'הנתונים הקודמים הוחזרו',
    restoredSummary: (sessions: number, sets: number) =>
      `${sessions === 1 ? 'אימון אחד' : '{sessions} אימונים'} · ${sets === 1 ? 'סט אחד' : '{sets} סטים'}`,
    importErrors: {
      format: 'הקובץ הזה אינו גיבוי של Spotter. יש לבחור קובץ בשם {file}, או {oldFile} מ‑Forma.',
      version: 'הגיבוי נוצר בגרסה חדשה יותר של Spotter. יש לעדכן את האפליקציה ולייבא שוב.',
      damaged: 'קובץ הגיבוי פגום ולא נקרא. כדאי לנסות עותק אחר.',
      read: 'הקובץ לא נפתח. אפשר לנסות שוב.',
      write: 'השחזור לא הצליח. הנתונים במכשיר לא השתנו.',
    },

    importTextTitle: 'ייבוא גיבוי מטקסט',
    importTextLabel: 'טקסט הגיבוי',
    importTextHint: 'יש להדביק את כל הגיבוי, בדיוק כפי שהועתק.',
    pasteText: 'הדבקה מהלוח',
    importTextConfirm: 'ייבוא הגיבוי',
    importTextErrors: {
      format: 'הטקסט הזה אינו גיבוי של Spotter. יש להעתיק שוב את כל הגיבוי ולהדביק כאן.',
      version: 'הגיבוי נוצר בגרסה חדשה יותר של Spotter. יש לעדכן את האפליקציה ולייבא שוב.',
      damaged: 'טקסט הגיבוי חסר או פגום. יש להעתיק שוב את כל הגיבוי.',
      read: 'לא ניתן לקרוא מהלוח. אפשר ללחוץ לחיצה ארוכה על התיבה ולהדביק.',
      empty: 'הלוח ריק. יש להעתיק קודם את טקסט הגיבוי.',
    },

    about: 'אודות',
    version: 'גרסה',
    privacy: 'הנתונים נשמרים רק במכשיר. בלי חשבון, בלי מעקב, עובד גם בלי רשת.',
    licences: 'רישיונות וקרדיטים',
    licencesHelp: 'האפליקציה בנויה בעזרת פרויקטי הקוד הפתוח האלה וה‑SDK של Garmin Connect IQ.',
    demosCredit: 'ההדגמות של התרגילים משתמשות בבובת התלת־ממד של Spotter.',
  },
})

/** Language names are always shown in their own language. */
export const LANGUAGE_NAMES = { he: 'עברית', en: 'English' } as const
