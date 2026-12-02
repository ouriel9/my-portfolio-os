import { defineStrings } from '@/i18n'

/** App-shell strings (tab bar, update prompt, route errors). */
export const shellStrings = defineStrings({
  en: {
    tabs: 'Main',
    updateAvailable: 'A new version of Forma is ready',
    reload: 'Reload',
    offlineReady: 'Forma now works offline',
    loadErrorTitle: 'This screen did not load',
    loadErrorBody: 'Check the connection once and reload. Your logged sets are saved on this device.',
    reloadApp: 'Reload Forma',
    saveFailed: 'The last change was not saved on this device. Free up storage space or reload Forma.',
  },
  he: {
    tabs: 'ניווט ראשי',
    updateAvailable: 'גרסה חדשה של Forma מוכנה',
    reload: 'רענון',
    offlineReady: 'Forma עובדת עכשיו גם בלי רשת',
    loadErrorTitle: 'המסך לא נטען',
    loadErrorBody: 'כדאי לבדוק את החיבור ולרענן. הסטים שנרשמו שמורים במכשיר.',
    reloadApp: 'רענון Forma',
    saveFailed: 'השינוי האחרון לא נשמר במכשיר. כדאי לפנות מקום אחסון או לרענן את Forma.',
  },
})
