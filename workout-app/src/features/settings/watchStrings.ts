import { defineStrings } from '@/i18n'

/**
 * v2 settings: the workout screen and the watch / music-button controls. Hebrew: impersonal,
 * gender-neutral (D14), verbal nouns on actions. Device names are filled by the caller.
 */
export const watchStrings = defineStrings({
  en: {
    workoutScreen: 'Workout screen',
    workoutScreenHelp: 'What starting or resuming a workout opens. The other view is always one tap away.',
    screenFocus: 'Focus mode',
    screenFocusHelp: 'One set at a time, with a big button and a rest timer after every set',
    screenClassic: 'Full log',
    screenClassicHelp: 'Every exercise and set on one page',

    watch: 'Watch and controls',
    androidOnly: 'Works in the Android app.',
    garmin: 'Garmin watch',
    garminUnavailable: "Garmin Connect isn't installed on this phone",
    garminDisabled: 'Off',
    garminSearching: 'Looking for the watch…',
    garminAppMissing: (device: string) => `The Spotter watch app isn't installed on ${device}`,
    garminConnected: (device: string) => `Connected · ${device}`,
    garminChecking: 'Checking…',
    openWatchApp: 'Open Garmin Connect',
    // The watch app is sideloaded (docs/GARMIN.md); Garmin Connect only shows the watch is paired.
    openWatchAppHelp: 'The watch app is not in the Connect IQ store: it is copied to GARMIN/APPS on the watch over USB.',
    media: 'Control with music buttons',
    mediaHelp:
      'Play / pause on the watch, headphones or lock screen starts and finishes sets, and Next ends the rest. During a workout these buttons stop controlling music.',
    watchLanguage: 'Watch language',
    watchLanguageHelp: 'Exercise names on the watch. Some watch fonts have no Hebrew letters.',
    // v3 (Garmin 2b, V3-SPEC §10.2 row 22; decisions 16, 21)
    recordGarmin: 'Save workouts to Garmin\u00a0Connect',
    recordGarminHelp:
      "The watch records heart rate and calories and saves the workout to Garmin Connect. While Spotter records, Garmin has no rep counting, Sets tab or muscle map; to keep those, turn this off and start Garmin's own Strength activity on the watch.",
    watchHr: 'Heart rate from the watch',
    watchHrHelp: 'Heart rate and calories show during the workout and are saved with it.',
    askOpen: 'Ask the watch to open Spotter',
    askOpenHelp: "If Spotter isn't open on the watch 20 seconds into a workout, the watch shows a prompt to open it. Once per workout.",
    watchAppOld: 'Update the watch app to record to Garmin',
    watchAppOldHelp: 'The Spotter app on the watch is an older version: it shows the sets but cannot record. Copy the new version to GARMIN/APPS on the watch.',
  },
  he: {
    workoutScreen: 'מסך האימון',
    workoutScreenHelp: 'מה נפתח בהתחלת אימון או בחזרה אליו. התצוגה השנייה תמיד במרחק לחיצה.',
    screenFocus: 'מצב מיקוד',
    screenFocusHelp: 'סט אחד בכל פעם, עם כפתור גדול וטיימר מנוחה אחרי כל סט',
    screenClassic: 'יומן מלא',
    screenClassicHelp: 'כל התרגילים והסטים בדף אחד',

    watch: 'שעון ושליטה',
    androidOnly: 'פועל באפליקציה לאנדרואיד.',
    garmin: 'שעון Garmin',
    garminUnavailable: 'Garmin Connect לא מותקן בטלפון',
    garminDisabled: 'כבוי',
    garminSearching: 'חיפוש השעון…',
    garminAppMissing: (device: string) => `אפליקציית Spotter לא מותקנת ב־${device}`,
    garminConnected: (device: string) => `מחובר · ${device}`,
    garminChecking: 'בדיקה…',
    openWatchApp: 'פתיחת Garmin Connect',
    openWatchAppHelp: 'אפליקציית השעון לא נמצאת בחנות Connect IQ: היא מועתקת בכבל USB לתיקייה GARMIN/APPS בשעון.',
    media: 'שליטה מכפתורי המוזיקה',
    mediaHelp:
      'הפעלה והשהיה בשעון, באוזניות או במסך הנעילה מתחילות ומסיימות סטים, ו״הבא״ מסיים את המנוחה. בזמן אימון הכפתורים האלה לא שולטים במוזיקה.',
    watchLanguage: 'שפת השעון',
    watchLanguageHelp: 'שמות התרגילים בשעון. בחלק מהשעונים אין גופן עברי.',
    recordGarmin: 'שמירת אימונים ב-Garmin\u00a0Connect',
    recordGarminHelp:
      'השעון מקליט דופק וקלוריות ושומר את האימון ב-Garmin Connect. בזמן שספוטר מקליט, אין ב-Garmin ספירת חזרות, לשונית סטים ומפת שרירים. כדי לקבל אותם, אפשר לכבות כאן ולהפעיל בשעון את ״אימון כוח״ של Garmin.',
    watchHr: 'דופק מהשעון',
    watchHrHelp: 'הדופק והקלוריות מוצגים בזמן האימון ונשמרים איתו.',
    askOpen: 'בקשה מהשעון לפתוח את ספוטר',
    askOpenHelp: 'אם ספוטר לא פתוח בשעון 20 שניות אחרי תחילת האימון, השעון מציג בקשה לפתוח אותו. פעם אחת בכל אימון.',
    watchAppOld: 'כדי להקליט ב-Garmin צריך לעדכן את אפליקציית השעון',
    watchAppOldHelp: 'אפליקציית ספוטר בשעון ישנה: היא מציגה את הסטים אבל לא מקליטה. צריך להעתיק את הגרסה החדשה לתיקייה GARMIN/APPS בשעון.',
  },
})
