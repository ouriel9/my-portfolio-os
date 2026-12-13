import { defineStrings } from '@/i18n'

/** App-shell strings (tab bar, update prompt, route errors, storage unavailable). */
export const shellStrings = defineStrings({
  en: {
    tabs: 'Main',
    updateAvailable: 'A new version of Spotter is ready',
    /** Another tab or window applied the update; this one reloads when the user chooses. */
    updateApplied: 'Spotter was updated in another window',
    reload: 'Reload',
    offlineReady: 'Spotter now works offline',
    loadErrorTitle: 'This screen did not load',
    loadErrorBody: 'Check the connection once and reload. Your logged sets are saved on this device.',
    reloadApp: 'Reload Spotter',
    saveFailed: 'The last change was not saved on this device. Free up storage space or reload Spotter.',
    storage: {
      blockedTitle: 'Spotter can’t save on this device',
      blockedBody:
        'This browser is blocking storage for this site, so nothing you log could be kept. It happens in private browsing, or when site data is blocked.',
      blockedSteps: [
        'Open Spotter in a regular window, not a private (incognito) one.',
        'Allow site data (cookies and site storage) for this site in the browser settings.',
      ],
      timeoutTitle: 'Storage isn’t responding',
      timeoutBody: 'Spotter couldn’t open its data on this device yet. Another Spotter tab may be holding it, or storage may be blocked.',
      timeoutSteps: [
        'Close other Spotter tabs and windows. Spotter opens by itself as soon as storage answers.',
        'In a private window, open Spotter in a regular one instead.',
      ],
      failedTitle: 'Spotter couldn’t open its data',
      failedBody: 'Storage on this device refused to open. Nothing was deleted by Spotter.',
      failedSteps: ['Free up some storage space on the device.', 'Close Spotter completely, then open it again.'],
      howTo: 'To fix it',
      retry: 'Try again',
    },
  },
  he: {
    tabs: 'ניווט ראשי',
    updateAvailable: 'גרסה חדשה של Spotter מוכנה',
    updateApplied: 'האפליקציה עודכנה בחלון אחר',
    reload: 'רענון',
    offlineReady: 'האפליקציה עובדת עכשיו גם בלי רשת',
    loadErrorTitle: 'המסך לא נטען',
    loadErrorBody: 'כדאי לבדוק את החיבור ולרענן. הסטים שנרשמו שמורים במכשיר.',
    reloadApp: 'רענון Spotter',
    saveFailed: 'השינוי האחרון לא נשמר במכשיר. כדאי לפנות מקום אחסון או לרענן את Spotter.',
    storage: {
      blockedTitle: 'האפליקציה לא יכולה לשמור במכשיר הזה',
      blockedBody:
        'הדפדפן חוסם את האחסון של האתר, ולכן אי אפשר לשמור את מה שנרשם. זה קורה בגלישה פרטית, או כשנתוני אתרים חסומים.',
      blockedSteps: [
        'לפתוח את Spotter בחלון רגיל, לא בגלישה פרטית (Incognito).',
        'לאפשר נתוני אתרים (קובצי Cookie ואחסון אתרים) לאתר הזה בהגדרות הדפדפן.',
      ],
      timeoutTitle: 'האחסון במכשיר לא מגיב',
      timeoutBody: 'האפליקציה עוד לא הצליחה לפתוח את הנתונים שלה במכשיר. ייתכן שלשונית אחרת של Spotter מחזיקה אותם, או שהאחסון חסום.',
      timeoutSteps: [
        'לסגור לשוניות וחלונות אחרים של Spotter. האפליקציה תיפתח מעצמה ברגע שהאחסון יגיב.',
        'בגלישה פרטית: לפתוח את Spotter בחלון רגיל.',
      ],
      failedTitle: 'האפליקציה לא הצליחה לפתוח את הנתונים',
      failedBody: 'האחסון במכשיר סירב להיפתח. שום דבר לא נמחק.',
      failedSteps: ['לפנות מעט מקום אחסון במכשיר.', 'לסגור את Spotter לגמרי ולפתוח מחדש.'],
      howTo: 'איך מתקנים',
      retry: 'ניסיון חוזר',
    },
  },
})
