import { defineStrings } from '@/i18n'

/**
 * v3 Garmin import screens (V3-SPEC §10.2 rows 22–25 and 46). Hebrew first, gender-neutral (D14):
 * verbal nouns for actions, "האפליקציה" as the subject, never second person. Numbers go through
 * <Num> / <Duration> via <Interp> `{n}` slots so they stay tabular LTR runs.
 */
export const importStrings = defineStrings({
  en: {
    /* ── Settings group (row 22) ── */
    group: 'Import from Garmin',
    hcRow: 'Import from Garmin via Health Connect',
    fileRow: 'Import a FIT or ZIP file',
    fileRowHelp: 'An activity exported from Garmin Connect on the web',
    statusConnected: 'Connected',
    statusConnectedAgo: 'Connected · last import {ago}',
    statusOff: 'Off',
    statusNotConnected: 'Not connected',
    statusNeedsUpdate: 'Health Connect needs an update',
    statusNotInstalled: 'Health Connect is not installed',
    statusAndroidOnly: 'In the Android app',
    statusChecking: 'Checking…',
    statusError: 'The last import failed',
    statusUnavailable: 'Health Connect is not available on this phone',
    autoLine: (list: string) => `Added automatically: ${list}`,
    autoNone: 'Every import waits for review in History',
    oldAndroid: 'Garmin’s sharing with Health Connect needs Android 14 or later. You can import a file from Garmin Connect on the web.',
    agoNow: 'just now',
    agoMin: (_n: number) => '{n} min ago',
    agoHours: (n: number) => (n === 1 ? '{n} hour ago' : '{n} hours ago'),
    agoDays: (n: number) => (n === 1 ? 'yesterday' : '{n} days ago'),

    /* ── Imports page ── */
    title: 'Import from Garmin',
    /** The page's own switch: its title and group already say Garmin and Health Connect (3.2.0). */
    hcSwitch: 'Automatic import',
    hcGroup: 'Health Connect',
    hcHelp: 'Garmin Connect shares each synced activity with Health Connect: turn it on in Garmin Connect › Settings › Health Connect.',
    importNow: 'Import now',
    importing: 'Importing…',
    autoImportHelp: 'At most every 15 minutes, only while the app is open. Nothing runs in the background.',
    autoTypes: 'Added automatically',
    autoTypesHelp: 'Other types wait in History for Add or Dismiss.',
    walks: 'Import walks',
    walksHelp: 'Walks come in as “Other” with the label Walk.',
    hcSettings: 'Health Connect settings',
    garminApp: 'Open Garmin Connect',
    install: 'Install Health Connect',
    update: 'Update Health Connect',
    missingHr: 'Heart rate is not allowed, so imports come in without it.',
    lastRun: 'Last import',
    /** `{a}` added, `{q}` queued (filled through <Interp>). */
    counts: (added: number, queued: number) =>
      added + queued === 0 ? 'No new activities' : [added ? '{a} added' : '', queued ? '{q} waiting in History' : ''].filter(Boolean).join(' · '),
    mergedLine: (n: number) => (n === 1 ? '{n} activity updated' : '{n} activities updated'),
    backfilledLine: (n: number) => (n === 1 ? 'Heart rate and calories added to {n} workout' : 'Heart rate and calories added to {n} workouts'),
    pendingInHistory: (n: number) => (n === 1 ? '{n} activity waits in History' : '{n} activities wait in History'),
    pendingHelp: 'Add, merge or dismiss each one there.',
    privacy: 'Read on this phone only. The app writes nothing to Health Connect, and nothing leaves the phone.',
    errors: {
      PERMISSION: 'No permission to read from Health Connect. Allow it in Health Connect’s settings.',
      RATE_LIMITED: 'Health Connect asked the app to wait. The import tries again later.',
      UNAVAILABLE: 'Health Connect is not available on this phone.',
      IO: 'Reading from Health Connect failed. Try again.',
      INVALID_ARGUMENT: 'Reading from Health Connect failed. Try again.',
      FAILED: 'Reading from Health Connect failed. Try again.',
    } as Record<string, string>,
    doneToast: (added: number, queued: number) =>
      added + queued === 0
        ? 'No new activities from Garmin'
        : added && queued
          ? `${added} added from Garmin, ${queued} waiting in History`
          : added
            ? added === 1
              ? '1 activity added from Garmin'
              : `${added} activities added from Garmin`
            : queued === 1
              ? '1 activity from Garmin waits in History'
              : `${queued} activities from Garmin wait in History`,
    viewHistory: 'View',

    /* ── Permission sheet (row 23, before the system screen) ── */
    permTitle: 'Connect to Health Connect',
    permRead: 'Spotter reads only workouts, heart rate, resting heart rate, calories, distance and speed that Garmin Connect recorded. It writes nothing, and nothing leaves the phone.',
    permUse: 'Garmin runs, matches and other activities join the training log, and workouts recorded in Spotter get their heart rate and calories.',
    permHistory: 'Activities older than 30 days are read only if the extra “past data” permission is allowed.',
    permRevoke: 'Access can be removed at any time in Health Connect’s settings.',
    permContinue: 'Continue to permissions',
    permNotNow: 'Not now',
    permDenied: 'Workouts were not allowed, so there is nothing to import. They can be allowed in Health Connect’s settings.',
    permDone: 'Connected. The first import reads the last 30 days.',
    permSideload: 'The permission screen did not open. Open Health Connect’s settings and allow Spotter there.',

    /* ── File import ── */
    fileGroup: 'File from Garmin Connect',
    fileHelp: 'On Garmin Connect on the web: an activity › the gear menu › Export Original. A FIT file from the watch works too.',
    choose: 'Choose a FIT or ZIP file',
    reading: 'Reading…',
    fileFound: (n: number) => (n === 1 ? '{n} activity in the file' : n === 0 ? 'No activity in the file' : '{n} activities in the files'),
    problems: {
      'not-fit': 'Not a FIT or ZIP file.',
      damaged: 'The file is damaged.',
      'not-activity': 'The file is not an activity (a course or a planned workout, for example).',
      empty: 'No activity to import in the file.',
      'no-fit-in-zip': 'No FIT file in the ZIP.',
      'bad-zip': 'The ZIP file is damaged.',
      'too-large': 'The file is too large.',
      unsupported: 'Not a FIT or ZIP file.',
    } as Record<string, string>,
    partial: 'The end of the file is missing; what was there was imported.',
    readFailed: 'The file could not be read. Try again.',

    /* ── History inbox (row 24) ── */
    inboxTitle: 'From Garmin',
    fromGarmin: (name: string) => `From Garmin: ${name}`,
    add: 'Add',
    dismiss: 'Dismiss',
    mergeQuestion: 'Merge with the manual log?',
    mergeHelp: (name: string) => `The log “${name}” keeps its effort and notes and takes Garmin’s time, heart rate and calories.`,
    merge: 'Merge',
    addSeparately: 'Add separately',
    whichType: 'Workout from Garmin, {time}: which type?',
    typeLabel: 'Activity type',
    mergedToast: 'Merged with the log',
    singlesOrDoubles: 'Singles or doubles?',
    removedQuestion: 'Removed in Garmin Connect. Remove here too?',
    remove: 'Remove',
    keep: 'Keep',
    removedToast: 'Activity removed',
    keptToast: 'The activity stays here',
    added: 'Added',
    dismissed: 'Dismissed',
    waiting: 'Waits for the running stopwatch to end',

    /* ── Effort chip (row 46) ── */
    effortQuestion: (name: string, day: string) => `How hard was ${day} ${name}?`,
    effortToday: 'today’s',
    effortYesterday: 'yesterday’s',
    effortWeekday: (weekday: string) => `${weekday}’s`,
    skip: 'Skip',
    effortSaved: 'Effort saved',

    /* ── Activity detail (row 25) ── */
    hrTitle: 'Heart rate',
    hrAvgMax: 'Avg {avg} · max {max}',
    zonesTitle: 'Time in zones',
    zone: (z: number) => `Zone ${z}`,
    noZones: 'Zones need a maximum heart rate or a birth year in the profile.',
    hrChart: (avg: number, max: number) => `Heart rate chart: average ${avg}, maximum ${max} beats per minute`,
    bpm: 'bpm',
  },
  he: {
    group: 'ייבוא מ‑Garmin',
    hcRow: 'ייבוא מ‑Garmin דרך Health Connect',
    fileRow: 'ייבוא קובץ FIT או ZIP',
    fileRowHelp: 'פעילות שיוצאה מ‑Garmin Connect באתר',
    statusConnected: 'מחובר',
    statusConnectedAgo: 'מחובר · ייבוא אחרון {ago}',
    statusOff: 'כבוי',
    statusNotConnected: 'לא מחובר',
    statusNeedsUpdate: 'צריך לעדכן את Health Connect',
    statusNotInstalled: 'Health Connect לא מותקן',
    statusAndroidOnly: 'באפליקציית האנדרואיד',
    statusChecking: 'בבדיקה…',
    statusError: 'הייבוא האחרון נכשל',
    statusUnavailable: 'Health Connect לא זמין בטלפון הזה',
    autoLine: (list: string) => `נכנסים אוטומטית: ${list}`,
    autoNone: 'כל ייבוא מחכה לבדיקה בהיסטוריה',
    oldAndroid: 'השיתוף של Garmin עם Health Connect דורש אנדרואיד 14 ומעלה. אפשר לייבא קובץ מ‑Garmin Connect באתר.',
    agoNow: 'ממש עכשיו',
    agoMin: (_n: number) => 'לפני {n} דק׳',
    agoHours: (n: number) => (n === 1 ? 'לפני שעה' : n === 2 ? 'לפני שעתיים' : 'לפני {n} שעות'),
    agoDays: (n: number) => (n === 1 ? 'אתמול' : n === 2 ? 'לפני יומיים' : 'לפני {n} ימים'),

    title: 'ייבוא מ‑Garmin',
    hcSwitch: 'ייבוא אוטומטי',
    hcGroup: 'Health Connect',
    hcHelp: 'Garmin Connect משתפת כל פעילות שסונכרנה עם Health Connect. ההפעלה נעשית ב‑Garmin Connect › הגדרות › Health Connect.',
    importNow: 'ייבוא עכשיו',
    importing: 'הייבוא מתבצע…',
    autoImportHelp: 'לכל היותר פעם ב‑15 דקות, ורק כשהאפליקציה פתוחה. שום דבר לא רץ ברקע.',
    autoTypes: 'נכנסים אוטומטית',
    autoTypesHelp: 'סוגים אחרים מחכים בהיסטוריה להוספה או להתעלמות.',
    walks: 'ייבוא הליכות',
    walksHelp: 'הליכות נכנסות כ״אחר״ עם התווית הליכה.',
    hcSettings: 'הגדרות Health Connect',
    garminApp: 'פתיחת Garmin Connect',
    install: 'התקנת Health Connect',
    update: 'עדכון Health Connect',
    missingHr: 'אין הרשאה לדופק, ולכן הייבוא נכנס בלי דופק.',
    lastRun: 'ייבוא אחרון',
    counts: (added: number, queued: number) =>
      added + queued === 0
        ? 'אין פעילויות חדשות'
        : [added ? (added === 1 ? 'נוספה אחת' : 'נוספו {a}') : '', queued ? (queued === 1 ? 'אחת מחכה בהיסטוריה' : '{q} מחכות בהיסטוריה') : ''].filter(Boolean).join(' · '),
    mergedLine: (n: number) => (n === 1 ? 'עודכנה פעילות אחת' : 'עודכנו {n} פעילויות'),
    backfilledLine: (n: number) => (n === 1 ? 'דופק וקלוריות נוספו לאימון אחד' : 'דופק וקלוריות נוספו ‑{n} אימונים'),
    pendingInHistory: (n: number) => (n === 1 ? 'פעילות אחת מחכה בהיסטוריה' : '{n} פעילויות מחכות בהיסטוריה'),
    pendingHelp: 'שם אפשר להוסיף, למזג או להתעלם מכל אחת.',
    privacy: 'הכול נקרא בטלפון בלבד. דבר לא נכתב ל‑Health Connect ודבר לא יוצא מהטלפון.',
    errors: {
      PERMISSION: 'אין הרשאה לקרוא מ‑Health Connect. אפשר לאשר בהגדרות Health Connect.',
      RATE_LIMITED: 'Health Connect ביקש להמתין. הייבוא ינסה שוב מאוחר יותר.',
      UNAVAILABLE: 'Health Connect לא זמין בטלפון הזה.',
      IO: 'הקריאה מ‑Health Connect נכשלה. אפשר לנסות שוב.',
      INVALID_ARGUMENT: 'הקריאה מ‑Health Connect נכשלה. אפשר לנסות שוב.',
      FAILED: 'הקריאה מ‑Health Connect נכשלה. אפשר לנסות שוב.',
    } as Record<string, string>,
    doneToast: (added: number, queued: number) =>
      added + queued === 0
        ? 'אין פעילויות חדשות מ‑Garmin'
        : added && queued
          ? `${added === 1 ? 'נוספה פעילות אחת' : `נוספו ${added} פעילויות`} מ‑Garmin, ${queued === 1 ? 'ועוד אחת מחכה בהיסטוריה' : `${queued} מחכות בהיסטוריה`}`
          : added
            ? added === 1
              ? 'נוספה פעילות אחת מ‑Garmin'
              : `נוספו ${added} פעילויות מ‑Garmin`
            : queued === 1
              ? 'פעילות אחת מ‑Garmin מחכה בהיסטוריה'
              : `${queued} פעילויות מ‑Garmin מחכות בהיסטוריה`,
    viewHistory: 'הצגה',

    permTitle: 'חיבור ל‑Health Connect',
    permRead: 'האפליקציה קוראת מ‑Health Connect רק אימונים, דופק, דופק במנוחה, קלוריות, מרחק ומהירות שנרשמו ב‑Garmin Connect. היא לא כותבת דבר, ושום מידע לא יוצא מהטלפון.',
    permUse: 'ריצות, משחקים ופעילויות אחרות מ‑Garmin נכנסים ליומן האימונים, ואימונים שנרשמו בספוטר מקבלים את הדופק והקלוריות שלהם.',
    permHistory: 'פעילויות מלפני יותר מ‑30 יום נקראות רק אם ניתנת גם ההרשאה לנתוני עבר.',
    permRevoke: 'אפשר לבטל את הגישה בכל עת בהגדרות Health Connect.',
    permContinue: 'מעבר לאישור ההרשאות',
    permNotNow: 'לא עכשיו',
    permDenied: 'לא ניתנה הרשאה לאימונים, ולכן אין מה לייבא. אפשר לאשר בהגדרות Health Connect.',
    permDone: 'מחובר. הייבוא הראשון קורא את 30 הימים האחרונים.',
    permSideload: 'מסך ההרשאות לא נפתח. אפשר לאשר את ספוטר בהגדרות Health Connect.',

    fileGroup: 'קובץ מ‑Garmin Connect',
    fileHelp: 'ב‑Garmin Connect באתר: פעילות › גלגל השיניים › ייצוא הקובץ המקורי. גם קובץ FIT מהשעון מתאים.',
    choose: 'בחירת קובץ FIT או ZIP',
    reading: 'הקריאה מתבצעת…',
    fileFound: (n: number) => (n === 1 ? 'פעילות אחת בקובץ' : n === 0 ? 'אין פעילות בקובץ' : '{n} פעילויות בקבצים'),
    problems: {
      'not-fit': 'הקובץ אינו FIT או ZIP.',
      damaged: 'הקובץ פגום.',
      'not-activity': 'הקובץ אינו פעילות (למשל מסלול או אימון מתוכנן).',
      empty: 'אין בקובץ פעילות לייבוא.',
      'no-fit-in-zip': 'אין קובץ FIT בתוך ה‑ZIP.',
      'bad-zip': 'קובץ ה‑ZIP פגום.',
      'too-large': 'הקובץ גדול מדי.',
      unsupported: 'הקובץ אינו FIT או ZIP.',
    } as Record<string, string>,
    partial: 'סוף הקובץ חסר; יובא מה שנמצא בו.',
    readFailed: 'לא ניתן היה לקרוא את הקובץ. אפשר לנסות שוב.',

    inboxTitle: 'מ‑Garmin',
    fromGarmin: (name: string) => `מ‑Garmin: ${name}`,
    add: 'הוספה',
    dismiss: 'התעלמות',
    mergeQuestion: 'מיזוג עם הרישום הידני?',
    mergeHelp: (name: string) => `הרישום ״${name}״ שומר את המאמץ וההערות ומקבל מ‑Garmin את הזמן, הדופק והקלוריות.`,
    merge: 'מיזוג',
    addSeparately: 'הוספה בנפרד',
    whichType: 'אימון מ‑Garmin, {time}: איזה סוג?',
    typeLabel: 'סוג הפעילות',
    mergedToast: 'מוזג עם הרישום',
    singlesOrDoubles: 'יחידים או זוגות?',
    removedQuestion: 'הפעילות נמחקה ב‑Garmin Connect. למחוק גם כאן?',
    remove: 'מחיקה',
    keep: 'השארה',
    removedToast: 'הפעילות נמחקה',
    keptToast: 'הפעילות נשארת כאן',
    added: 'נוספה',
    dismissed: 'התעלמות נשמרה',
    waiting: 'מחכה לסיום הסטופר הפעיל',

    effortQuestion: (name: string, day: string) => `${name} ${day}: כמה קשה היה?`,
    effortToday: 'היום',
    effortYesterday: 'אתמול',
    effortWeekday: (weekday: string) => `ב${weekday}`,
    skip: 'דילוג',
    effortSaved: 'המאמץ נשמר',

    hrTitle: 'דופק',
    hrAvgMax: 'ממוצע {avg} · מרבי {max}',
    zonesTitle: 'זמן באזורים',
    zone: (z: number) => `אזור ${z}`,
    noZones: 'אזורי דופק דורשים דופק מרבי או שנת לידה בפרופיל.',
    hrChart: (avg: number, max: number) => `גרף דופק: ממוצע ${avg}, מרבי ${max} פעימות לדקה`,
    bpm: 'פעימות לדקה',
  },
})
