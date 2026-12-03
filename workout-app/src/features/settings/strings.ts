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
    language: 'Language',
    units: 'Weight units',
    unitsHelp: 'The bar and plates switch to the standard set for that unit.',
    unitNames: { kg: 'Kilograms (kg)', lb: 'Pounds (lb)' },
    unitShort: { kg: 'kg', lb: 'lb' },
    theme: 'Appearance',
    themeNames: { system: 'Match the phone', dark: 'Dark', light: 'Light' },
    weekStart: 'Week starts on',
    weekDays: { sun: 'Sunday', mon: 'Monday' },

    logging: 'Logging',
    rpe: 'RPE column',
    rpeHelp: 'Rate the effort of each set. Optional.',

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
    exportCsv: 'Export sets as CSV',
    exportCsvHelp: 'For spreadsheets',
    storage: 'Storage on this device',
    storageProtected: 'Protected from automatic cleanup',
    storageUnprotected: 'Not protected: the browser may clear it when space runs low',
    storageUnknown: 'Storage details are not available here',
    protect: 'Protect data',
    protectFailed: 'The browser did not allow it. Installing Forma to the home screen usually does.',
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
    copied: 'Copied. Paste it into a note or an email to keep it.',
    copyFailed: 'Copying failed. Use Save file instead.',
    shareFailed: 'Sharing failed. Use Save file instead.',
    exportFailed: 'The export did not finish. Try again.',
    nativeHint: 'If no file appears in Downloads, use Copy as text and keep it in a note.',

    // Import
    importTitle: 'Replace all data with this backup?',
    importBody: (sessions: number, sets: number, programs: number) =>
      `Backup from {date}: ${sessions === 1 ? '{sessions} workout' : '{sessions} workouts'}, ${sets === 1 ? '{sets} set' : '{sets} sets'}, ${programs === 1 ? '{programs} program' : '{programs} programs'}. Everything on this device now will be replaced.`,
    importConfirm: 'Replace all data',
    /** Sets of a workout that is not in the file (a trimmed or partial backup) are not imported. */
    importDropped: (n: number) =>
      n === 1 ? 'One set that belongs to no workout in the file will be left out.' : '{n} sets that belong to no workout in the file will be left out.',
    /** The device's display settings survive a restore (only data is replaced). */
    importKeeps: 'This device keeps its language ({language}), units ({units}) and appearance.',
    /** Fresh install: nothing to keep yet. */
    importTakesDisplay: 'Language, units and appearance come from the backup.',
    importDone: 'Backup restored',
    importUndone: 'Your previous data is back',
    restoredSummary: (sessions: number, sets: number) =>
      `${sessions === 1 ? '{sessions} workout' : '{sessions} workouts'} · ${sets === 1 ? '{sets} set' : '{sets} sets'}`,
    importErrors: {
      format: 'This file is not a Forma backup. Choose a file named {file}.',
      version: 'This backup comes from a newer version of Forma. Update the app, then import it again.',
      damaged: 'This backup file is damaged and could not be read. Try another copy.',
      read: 'The file could not be opened. Try again.',
      write: 'The backup could not be restored. Your data was not changed.',
    },

    about: 'About',
    version: 'Version',
    privacy: 'Your data is stored only on this device. No account, no tracking, works offline.',
    licences: 'Licences and credits',
    licencesHelp: 'Forma is built with these open-source projects.',
    demosCredit: 'Exercise demos use Forma’s own 3D mannequin.',
  },
  he: {
    title: 'הגדרות',

    general: 'כללי',
    language: 'שפה',
    units: 'יחידות משקל',
    unitsHelp: 'המוט והפלטות יעברו לסט הרגיל של היחידה הזו.',
    unitNames: { kg: 'קילוגרם (ק״ג)', lb: 'ליברות (ליב׳)' },
    unitShort: { kg: 'ק״ג', lb: 'ליב׳' },
    theme: 'מראה',
    themeNames: { system: 'לפי הטלפון', dark: 'כהה', light: 'בהיר' },
    weekStart: 'השבוע מתחיל ביום',
    weekDays: { sun: 'ראשון', mon: 'שני' },

    logging: 'רישום',
    rpe: 'עמודת RPE',
    rpeHelp: 'דירוג המאמץ של כל סט. לא חובה.',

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
    exportCsv: 'ייצוא סטים ל־CSV',
    exportCsvHelp: 'לגיליון אלקטרוני',
    storage: 'אחסון במכשיר',
    storageProtected: 'מוגן מפני מחיקה אוטומטית',
    storageUnprotected: 'לא מוגן: הדפדפן עלול למחוק כשנגמר המקום',
    storageUnknown: 'פרטי האחסון לא זמינים כאן',
    protect: 'הגנה על הנתונים',
    protectFailed: 'הדפדפן לא אישר. התקנת Forma למסך הבית בדרך כלל פותרת את זה.',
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
    copied: 'הועתק. אפשר להדביק בפתק או במייל ולשמור.',
    copyFailed: 'ההעתקה לא הצליחה. אפשר לשמור כקובץ.',
    shareFailed: 'השיתוף לא הצליח. אפשר לשמור כקובץ.',
    exportFailed: 'הייצוא לא הסתיים. אפשר לנסות שוב.',
    nativeHint: 'אם הקובץ לא מופיע בהורדות, אפשר להעתיק כטקסט ולשמור בפתק.',

    importTitle: 'החלפת כל הנתונים בגיבוי?',
    importBody: (sessions: number, sets: number, programs: number) =>
      `גיבוי מ־{date}: ${sessions === 1 ? 'אימון אחד' : '{sessions} אימונים'}, ${sets === 1 ? 'סט אחד' : '{sets} סטים'}, ${programs === 1 ? 'תוכנית אחת' : '{programs} תוכניות'}. כל מה שיש עכשיו במכשיר יוחלף.`,
    importConfirm: 'החלפת כל הנתונים',
    importDropped: (n: number) => (n === 1 ? 'סט אחד שלא שייך לאף אימון בקובץ לא ייובא.' : '{n} סטים שלא שייכים לאף אימון בקובץ לא ייובאו.'),
    importKeeps: 'השפה ({language}), יחידות המשקל ({units}) והמראה של המכשיר הזה לא ישתנו.',
    importTakesDisplay: 'השפה, יחידות המשקל והמראה יילקחו מהגיבוי.',
    importDone: 'הגיבוי שוחזר',
    importUndone: 'הנתונים הקודמים הוחזרו',
    restoredSummary: (sessions: number, sets: number) =>
      `${sessions === 1 ? 'אימון אחד' : '{sessions} אימונים'} · ${sets === 1 ? 'סט אחד' : '{sets} סטים'}`,
    importErrors: {
      format: 'הקובץ הזה אינו גיבוי של Forma. יש לבחור קובץ בשם {file}.',
      version: 'הגיבוי נוצר בגרסה חדשה יותר של Forma. יש לעדכן את האפליקציה ולייבא שוב.',
      damaged: 'קובץ הגיבוי פגום ולא נקרא. כדאי לנסות עותק אחר.',
      read: 'הקובץ לא נפתח. אפשר לנסות שוב.',
      write: 'השחזור לא הצליח. הנתונים במכשיר לא השתנו.',
    },

    about: 'אודות',
    version: 'גרסה',
    privacy: 'הנתונים נשמרים רק במכשיר. בלי חשבון, בלי מעקב, עובד גם בלי רשת.',
    licences: 'רישיונות וקרדיטים',
    licencesHelp: 'Forma בנויה בעזרת פרויקטי הקוד הפתוח האלה.',
    demosCredit: 'ההדגמות של התרגילים משתמשות בבובת התלת־ממד של Forma.',
  },
})

/** Language names are always shown in their own language. */
export const LANGUAGE_NAMES = { he: 'עברית', en: 'English' } as const
