import { defineStrings } from '@/i18n'

/** App-shell strings (tab bar, update prompt, route errors, storage unavailable). */
export const shellStrings = defineStrings({
  en: {
    tabs: 'Main',
    updateAvailable: 'A new version of Forma is ready',
    /** Another tab or window applied the update; this one reloads when the user chooses. */
    updateApplied: 'Forma was updated in another window',
    reload: 'Reload',
    offlineReady: 'Forma now works offline',
    loadErrorTitle: 'This screen did not load',
    loadErrorBody: 'Check the connection once and reload. Your logged sets are saved on this device.',
    reloadApp: 'Reload Forma',
    saveFailed: 'The last change was not saved on this device. Free up storage space or reload Forma.',
    storage: {
      blockedTitle: 'Forma can’t save on this device',
      blockedBody:
        'This browser is blocking storage for this site, so nothing you log could be kept. It happens in private browsing, or when site data is blocked.',
      blockedSteps: [
        'Open Forma in a regular window, not a private (incognito) one.',
        'Allow site data (cookies and site storage) for this site in the browser settings.',
      ],
      timeoutTitle: 'Storage isn’t responding',
      timeoutBody: 'Forma couldn’t open its data on this device yet. Another Forma tab may be holding it, or storage may be blocked.',
      timeoutSteps: [
        'Close other Forma tabs and windows. Forma opens by itself as soon as storage answers.',
        'In a private window, open Forma in a regular one instead.',
      ],
      failedTitle: 'Forma couldn’t open its data',
      failedBody: 'Storage on this device refused to open. Nothing was deleted by Forma.',
      failedSteps: ['Free up some storage space on the device.', 'Close Forma completely, then open it again.'],
      howTo: 'To fix it',
      retry: 'Try again',
    },
  },
  he: {
    tabs: 'ניווט ראשי',
    updateAvailable: 'גרסה חדשה של Forma מוכנה',
    updateApplied: 'Forma עודכנה בחלון אחר',
    reload: 'רענון',
    offlineReady: 'Forma עובדת עכשיו גם בלי רשת',
    loadErrorTitle: 'המסך לא נטען',
    loadErrorBody: 'כדאי לבדוק את החיבור ולרענן. הסטים שנרשמו שמורים במכשיר.',
    reloadApp: 'רענון Forma',
    saveFailed: 'השינוי האחרון לא נשמר במכשיר. כדאי לפנות מקום אחסון או לרענן את Forma.',
    storage: {
      blockedTitle: 'Forma לא יכולה לשמור במכשיר הזה',
      blockedBody:
        'הדפדפן חוסם את האחסון של האתר, ולכן אי אפשר לשמור את מה שנרשם. זה קורה בגלישה פרטית, או כשנתוני אתרים חסומים.',
      blockedSteps: [
        'לפתוח את Forma בחלון רגיל, לא בגלישה פרטית (Incognito).',
        'לאפשר נתוני אתרים (קובצי Cookie ואחסון אתרים) לאתר הזה בהגדרות הדפדפן.',
      ],
      timeoutTitle: 'האחסון במכשיר לא מגיב',
      timeoutBody: 'Forma עוד לא הצליחה לפתוח את הנתונים שלה במכשיר. ייתכן שלשונית אחרת של Forma מחזיקה אותם, או שהאחסון חסום.',
      timeoutSteps: [
        'לסגור לשוניות וחלונות אחרים של Forma. ‏Forma תיפתח מעצמה ברגע שהאחסון יגיב.',
        'בגלישה פרטית: לפתוח את Forma בחלון רגיל.',
      ],
      failedTitle: 'Forma לא הצליחה לפתוח את הנתונים',
      failedBody: 'האחסון במכשיר סירב להיפתח. Forma לא מחקה שום דבר.',
      failedSteps: ['לפנות מעט מקום אחסון במכשיר.', 'לסגור את Forma לגמרי ולפתוח אותה מחדש.'],
      howTo: 'איך מתקנים',
      retry: 'ניסיון חוזר',
    },
  },
})
