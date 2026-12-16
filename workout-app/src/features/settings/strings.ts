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
    // 3.2.0 (D59): the home lists the groups; each opens its own page.
    workout: 'Workout',
    workoutSummary: 'Workout screen, screen on, effort, muscle maps',
    muscleMaps: 'Muscle maps',
    timerSummary: 'Default rest, the count, alerts',
    watchSummary: 'Garmin, watch fields, music buttons, import',
    platesSummary: 'The bar and the plates you have',
    stretchSummary: 'Dominant hand, backhand',
    profileSummary: 'Sex, birth year, heart rate',
    dataSummary: 'Backup, restore, export',
    aboutSummary: 'Version, licences, privacy',
    language: 'Language',
    units: 'Weight units',
    unitsGroup: 'Units',
    weight: 'Weight',
    unitsHelp: 'The bar and plates switch to the standard set for that unit.',
    unitNames: { kg: 'Kilograms (kg)', lb: 'Pounds (lb)' },
    unitShort: { kg: 'kg', lb: 'lb' },
    theme: 'Appearance',
    themeNames: { system: 'Match the phone', dark: 'Dark', light: 'Light' },
    weekStart: 'Week starts on',
    weekDays: { sun: 'Sunday', mon: 'Monday' },
    weekAuto: 'By language',
    weekAutoHelp: 'Sunday in Hebrew, Monday in English',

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
    sessionEffortHelp: 'A skippable 0–10 at the end. It feeds the weekly load.',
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
    workout: 'אימון',
    workoutSummary: 'מסך האימון, מסך דולק, מאמץ, מפות שרירים',
    muscleMaps: 'מפות שרירים',
    timerSummary: 'ברירת מחדל למנוחה, הספירה, התראות',
    watchSummary: 'Garmin, שדות בשעון, כפתורי מוזיקה, ייבוא',
    platesSummary: 'המוט והפלטות שיש בחדר הכושר',
    stretchSummary: 'יד דומיננטית, בקהנד',
    profileSummary: 'מין, שנת לידה, דופק',
    dataSummary: 'גיבוי, שחזור, ייצוא',
    aboutSummary: 'גרסה, רישיונות, פרטיות',
    language: 'שפה',
    units: 'יחידות משקל',
    unitsGroup: 'יחידות',
    weight: 'משקל',
    unitsHelp: 'המוט והפלטות יעברו לסט הרגיל של היחידה הזו.',
    unitNames: { kg: 'קילוגרם (ק״ג)', lb: 'ליברות (ליב׳)' },
    unitShort: { kg: 'ק״ג', lb: 'ליב׳' },
    theme: 'מראה',
    themeNames: { system: 'לפי הטלפון', dark: 'כהה', light: 'בהיר' },
    weekStart: 'השבוע מתחיל ביום',
    weekDays: { sun: 'ראשון', mon: 'שני' },
    weekAuto: 'לפי השפה',
    weekAutoHelp: 'ראשון בעברית, שני באנגלית',

    rpe: 'עמודת RPE',
    rpeHelp: 'דירוג המאמץ של כל סט. לא חובה.',
    distance: 'מרחק',
    distanceNames: { km: 'קילומטרים (ק״מ)', mi: 'מיילים' },
    distanceShort: { km: 'ק״מ', mi: 'מייל' },
    treadmillSpeed: 'מהירות בהליכון',
    speedNames: { kmh: 'קמ״ש', mph: 'mph' },
    speedHelp: 'בטופס הרישום אפשר להחליף לכל רישום. הקצב מוצג לצדה בכל מקרה.',
    sessionEffort: 'שאלה על קושי האימון',
    sessionEffortHelp: '0–10 בסוף האימון, אפשר לדלג. נכנס לעומס השבועי.',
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
  fr: {
    title: 'Paramètres',

    general: 'Général',
    workout: 'Séance',
    workoutSummary: 'Écran de séance, écran allumé, effort, cartes musculaires',
    muscleMaps: 'Cartes musculaires',
    timerSummary: 'Repos par défaut, compteur, alertes',
    watchSummary: 'Garmin, champs de la montre, boutons multimédias, import',
    platesSummary: 'La barre et les disques disponibles',
    stretchSummary: 'Main dominante, revers',
    profileSummary: 'Sexe, année de naissance, fréquence cardiaque',
    dataSummary: 'Sauvegarde, restauration, export',
    aboutSummary: 'Version, licences, confidentialité',
    language: 'Langue',
    units: 'Unité de poids',
    unitsGroup: 'Unités',
    weight: 'Poids',
    unitsHelp: 'La barre et les disques passent à l’équipement standard de cette unité.',
    unitNames: { kg: 'Kilogrammes (kg)', lb: 'Livres (lb)' },
    unitShort: { kg: 'kg', lb: 'lb' },
    theme: 'Apparence',
    themeNames: { system: 'Selon le téléphone', dark: 'Sombre', light: 'Clair' },
    weekStart: 'Premier jour de la semaine',
    weekDays: { sun: 'Dimanche', mon: 'Lundi' },
    weekAuto: 'Selon la langue',
    weekAutoHelp: 'Dimanche en hébreu, lundi en anglais et en français',

    rpe: 'Colonne RPE',
    rpeHelp: 'Noter l’effort de chaque série. Facultatif.',
    distance: 'Distance',
    distanceNames: { km: 'Kilomètres (km)', mi: 'Miles (mi)' },
    distanceShort: { km: 'km', mi: 'mi' },
    treadmillSpeed: 'Vitesse sur tapis',
    speedNames: { kmh: 'km/h', mph: 'mph' },
    speedHelp: 'L’unité peut être changée à chaque saisie dans le formulaire. L’allure s’affiche à côté dans tous les cas.',
    sessionEffort: 'Demander l’effort ressenti',
    sessionEffortHelp: 'Une note de 0 à 10 en fin de séance, facultative. Elle alimente la charge d’entraînement de la semaine.',
    profile: 'Profil',
    sex: 'Sexe',
    sexNames: { male: 'Homme', female: 'Femme', unset: 'Non renseigné' },
    birthYear: 'Année de naissance',
    restingHr: 'Fréquence cardiaque au repos',
    maxHr: 'Fréquence cardiaque maximale',
    bpm: 'bpm',
    notSetProfile: 'Non renseigné',
    profileFooter: 'Ces données servent uniquement à estimer les calories et les zones cardiaques. Elles restent sur ce téléphone et dans vos fichiers de sauvegarde, et ne sont jamais envoyées ailleurs.',
    clearValue: 'Effacer',
    invalidRange: (lo: number, hi: number) => `Un nombre entre ${lo} et ${hi}.`,

    plates: 'Barre et disques',


    data: 'Données',
    exportBackup: 'Exporter une sauvegarde',
    exportBackupHelp: 'Un seul fichier JSON avec toutes les données',
    importBackup: 'Importer une sauvegarde',
    importBackupHelp: 'Remplace les données de cet appareil',
    importText: 'Importer depuis un texte',
    importTextHelp: 'Coller une sauvegarde copiée sous forme de texte',
    exportCsv: 'Exporter les séries en CSV',
    exportCsvHelp: 'Pour les tableurs',
    storage: 'Stockage sur cet appareil',
    storageProtected: 'Protégé contre le nettoyage automatique',
    storageUnprotected: 'Non protégé : le navigateur peut l’effacer s’il manque d’espace',
    storageUnknown: 'Détails du stockage indisponibles ici',
    protect: 'Protéger les données',
    protectFailed: 'Le navigateur ne l’a pas autorisé. Installer Spotter sur l’écran d’accueil le permet en général.',
    dataFooter: 'Exportez une sauvegarde de temps en temps et conservez-la ailleurs que sur ce téléphone.',

    deleteAll: 'Supprimer toutes les données',
    deleteAllTitle: 'Supprimer toutes les données ?',
    deleteAllBody: 'Toutes les séances, séries, programmes et paramètres de cet appareil seront supprimés. Exportez d’abord une sauvegarde si vous risquez d’en avoir besoin.',
    deleteAllDone: 'Toutes les données ont été supprimées',

    exportTitle: 'Exporter une sauvegarde',
    exportCsvTitle: 'Exporter les séries',
    exportSummary: (sessions: number, sets: number) =>
      `${sessions < 2 ? '{sessions} séance' : '{sessions} séances'} · ${sets < 2 ? '{sets} série' : '{sets} séries'} · {size}`,
    exportCsvSummary: (sets: number) => `${sets < 2 ? '{sets} série' : '{sets} séries'} · {size}`,
    saveFile: 'Enregistrer le fichier',
    share: 'Partager',
    copyText: 'Copier en texte',
    saved: (name: string) => `Fichier enregistré : ${name}`,
    saveFailed: 'Le fichier n’a pas été enregistré. Réessayez, ou utilisez « Copier en texte ».',
    copied: 'Copié. Conservez-le dans une note ou un e-mail ; « Importer depuis un texte » permet de le restaurer.',
    copiedCsv: 'Copié. Collez-le dans un tableur.',
    copyFailed: 'La copie a échoué. Utilisez plutôt « Enregistrer le fichier ».',
    shareFailed: 'Le partage a échoué. Utilisez plutôt « Enregistrer le fichier ».',
    exportFailed: 'L’export n’a pas abouti. Réessayez.',
    nativeHint: '« Enregistrer le fichier » vous demande où le conserver, par exemple dans Téléchargements ou un dossier dans le cloud.',

    importTitle: 'Remplacer toutes les données par cette sauvegarde ?',
    importBody: (sessions: number, sets: number, programs: number) =>
      `Sauvegarde du {date} : ${sessions < 2 ? '{sessions} séance' : '{sessions} séances'}, ${sets < 2 ? '{sets} série' : '{sets} séries'}, ${programs < 2 ? '{programs} programme' : '{programs} programmes'}. Tout ce qui se trouve actuellement sur cet appareil sera remplacé.`,
    importConfirm: 'Remplacer toutes les données',
    importDropped: (n: number) =>
      n < 2 ? 'Une série qui n’appartient à aucune séance du fichier sera ignorée.' : '{n} séries qui n’appartiennent à aucune séance du fichier seront ignorées.',
    importActivities: (n: number) => (n < 2 ? 'Elle contient aussi une activité.' : 'Elle contient aussi {n} activités.'),
    importRemovesActivities: (n: number) =>
      n < 2
        ? 'Une activité présente sur ce téléphone ne figure pas dans cette sauvegarde et sera supprimée.'
        : '{n} activités présentes sur ce téléphone ne figurent pas dans cette sauvegarde et seront supprimées.',
    importRemovesLive: 'Y compris l’activité en cours.',
    importRemovesHeartRate: (n: number) =>
      n < 2
        ? 'Un enregistrement de fréquence cardiaque absent de cette sauvegarde sera aussi supprimé.'
        : '{n} enregistrements de fréquence cardiaque absents de cette sauvegarde seront aussi supprimés.',
    importRemovesRoutines: (n: number) =>
      n < 2
        ? 'Une routine d’étirements absente de cette sauvegarde sera aussi supprimée.'
        : '{n} routines d’étirements absentes de cette sauvegarde seront aussi supprimées.',
    importRepairs: {
      duplicateActivities: (n: number) =>
        n < 2
          ? 'Une activité figure deux fois dans le fichier ; seule sa copie la plus récente sera importée.'
          : '{n} activités figurent plusieurs fois dans le fichier ; seule la copie la plus récente de chacune sera importée.',
      clearedActivityLinks: (n: number) =>
        n < 2
          ? 'Une activité faisait partie d’une séance absente du fichier ; elle sera importée séparément.'
          : '{n} activités faisaient partie de séances absentes du fichier ; elles seront importées séparément.',
      droppedHeartRate: (n: number) =>
        n < 2
          ? 'Un enregistrement de fréquence cardiaque ne se rattache à rien dans le fichier et sera ignoré.'
          : '{n} enregistrements de fréquence cardiaque ne se rattachent à rien dans le fichier et seront ignorés.',
      clearedAfterSession: (n: number) =>
        n < 2
          ? 'Une séance d’étirements suivait une séance absente du fichier ; elle sera importée séparément.'
          : '{n} séances d’étirements suivaient des séances absentes du fichier ; elles seront importées séparément.',
      droppedTennisFields: (n: number) =>
        n < 2
          ? 'Le détail du score d’un match de tennis est endommagé dans le fichier ; le match sera importé sans ce détail.'
          : 'Le détail du score de {n} matchs de tennis est endommagé dans le fichier ; ils seront importés sans ce détail.',
    },
    importKeeps: 'Cet appareil conserve sa langue ({language}), ses unités ({units}) et son apparence.',
    importTakesDisplay: 'La langue, les unités et l’apparence proviennent de la sauvegarde.',
    importDone: 'Sauvegarde restaurée',
    importUndone: 'Données précédentes rétablies',
    restoredSummary: (sessions: number, sets: number) =>
      `${sessions < 2 ? '{sessions} séance' : '{sessions} séances'} · ${sets < 2 ? '{sets} série' : '{sets} séries'}`,
    importErrors: {
      format: 'Ce fichier n’est pas une sauvegarde Spotter. Choisissez un fichier nommé {file}, ou {oldFile} provenant de Forma.',
      version: 'Cette sauvegarde provient d’une version plus récente de Spotter. Mettez l’application à jour, puis importez-la de nouveau.',
      damaged: 'Ce fichier de sauvegarde est endommagé et n’a pas pu être lu. Essayez une autre copie.',
      read: 'Impossible d’ouvrir le fichier. Réessayez.',
      write: 'La sauvegarde n’a pas pu être restaurée. Vos données n’ont pas été modifiées.',
    },

    importTextTitle: 'Importer une sauvegarde depuis un texte',
    importTextLabel: 'Texte de la sauvegarde',
    importTextHint: 'Collez la sauvegarde entière, exactement telle qu’elle a été copiée.',
    pasteText: 'Coller depuis le presse-papiers',
    importTextConfirm: 'Importer la sauvegarde',
    importTextErrors: {
      format: 'Ce texte n’est pas une sauvegarde Spotter. Copiez de nouveau la sauvegarde entière et collez-la ici.',
      version: 'Cette sauvegarde provient d’une version plus récente de Spotter. Mettez l’application à jour, puis importez-la de nouveau.',
      damaged: 'Ce texte de sauvegarde est incomplet ou endommagé. Copiez de nouveau la sauvegarde entière.',
      read: 'Impossible de lire le presse-papiers. Appuyez de manière prolongée sur le champ pour coller.',
      empty: 'Le presse-papiers est vide. Copiez d’abord le texte de la sauvegarde.',
    },

    about: 'À propos',
    version: 'Version',
    privacy: 'Vos données sont stockées uniquement sur cet appareil. Aucun compte, aucun suivi, et tout fonctionne hors connexion.',
    licences: 'Licences et crédits',
    licencesHelp: 'Spotter s’appuie sur ces projets open source et sur le SDK Connect IQ de Garmin.',
    demosCredit: 'Les démonstrations d’exercices utilisent le mannequin 3D propre à Spotter.',
  },
})

/** Language names are always shown in their own language. */
export { LANGUAGE_NAMES } from '@/i18n'
