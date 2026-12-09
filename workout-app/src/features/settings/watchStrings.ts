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
  },
})
