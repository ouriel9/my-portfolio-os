import { defineStrings } from '@/i18n'

export const onboardingStrings = defineStrings({
  en: {
    step: (n: number, of: number) => `Step ${n} of ${of}`,
    continue: 'Continue',
    back: 'Back',

    /** One quiet line under the Spotter wordmark on the first screen. */
    tagline: 'A strength training log with 3D exercise demos.',

    /** Also shown under the title in the other languages, for someone who can't read this one. */
    languageTitle: 'App language',

    unitsTitle: 'Weight units',
    unitsBody: 'You can change this any time in Settings.',
    kg: 'Kilograms',
    lb: 'Pounds',
    kgShort: 'kg',
    lbShort: 'lb',

    programTitle: 'Training program',
    programBody: 'The A/B program is ready to go. Every exercise, set and rest can be edited later.',
    buildOwn: 'I’ll build my own later',
    buildOwnBody: 'Start with no program',
    exercises: (n: number) => `${n} exercises`,
    showExercises: 'Show the exercises',
    hideExercises: 'Hide the exercises',

    alertsTitle: 'Rest timer alerts',
    alertsBody: 'So you know rest is over, even with the screen off or another app open.',
    enableAlerts: 'Turn on alerts',
    notNow: 'Not now',
    finish: 'Finish setup',
    alertsLater: 'You can change this later in Settings.',
    alertsOn: 'Alerts are on.',
    alertsDenied: 'Alerts are blocked. You can turn them on in the phone settings.',
    alertsDeniedWeb: 'Alerts are blocked for this site. You can allow them in the browser’s site settings.',
    alertsUnsupported: 'This browser can’t show alerts. The timer still shows on screen.',
  },
  he: {
    step: (n: number, of: number) => `שלב ${n} מתוך ${of}`,
    continue: 'המשך',
    back: 'חזרה',

    tagline: 'יומן אימוני כוח עם הדגמות תרגילים בתלת־ממד.',

    languageTitle: 'שפת האפליקציה',

    unitsTitle: 'יחידות משקל',
    unitsBody: 'אפשר לשנות בכל רגע בהגדרות.',
    kg: 'קילוגרם',
    lb: 'ליברות',
    kgShort: 'ק״ג',
    lbShort: 'ליב׳',

    programTitle: 'תוכנית אימונים',
    programBody: 'תוכנית A/B מוכנה. כל תרגיל, סט ומנוחה ניתנים לעריכה בהמשך.',
    buildOwn: 'אבנה תוכנית משלי בהמשך',
    buildOwnBody: 'מתחילים בלי תוכנית',
    exercises: (n: number) => `${n} תרגילים`,
    showExercises: 'הצגת התרגילים',
    hideExercises: 'הסתרת התרגילים',

    alertsTitle: 'התראה בסוף המנוחה',
    alertsBody: 'כדי לדעת שהמנוחה נגמרה גם כשהמסך כבוי או כשאפליקציה אחרת פתוחה.',
    enableAlerts: 'הפעלת התראות',
    notNow: 'לא עכשיו',
    finish: 'סיום ההגדרה',
    alertsLater: 'אפשר לשנות את זה בהמשך בהגדרות.',
    alertsOn: 'ההתראות פעילות.',
    alertsDenied: 'ההתראות חסומות. אפשר להפעיל אותן בהגדרות הטלפון.',
    alertsDeniedWeb: 'ההתראות חסומות לאתר הזה. אפשר לאשר אותן בהגדרות האתר בדפדפן.',
    alertsUnsupported: 'הדפדפן הזה לא מציג התראות. הטיימר עדיין מופיע על המסך.',
  },
  fr: {
    step: (n: number, of: number) => `Étape ${n} sur ${of}`,
    continue: 'Continuer',
    back: 'Retour',

    tagline: 'Un carnet de musculation, avec des démonstrations d’exercices en 3D.',

    languageTitle: 'Langue de l’application',

    unitsTitle: 'Unité de poids',
    unitsBody: 'Modifiable à tout moment dans les paramètres.',
    kg: 'Kilogrammes',
    lb: 'Livres',
    kgShort: 'kg',
    lbShort: 'lb',

    programTitle: 'Programme d’entraînement',
    programBody: 'Le programme A/B est prêt. Exercices, séries et temps de repos restent modifiables par la suite.',
    buildOwn: 'Je créerai le mien plus tard',
    buildOwnBody: 'Commencer sans programme',
    exercises: (n: number) => `${n} exercice${n < 2 ? '' : 's'}`,
    showExercises: 'Afficher les exercices',
    hideExercises: 'Masquer les exercices',

    alertsTitle: 'Alertes de fin de repos',
    alertsBody: 'Pour savoir quand le repos est terminé, même écran éteint ou dans une autre application.',
    enableAlerts: 'Activer les alertes',
    notNow: 'Plus tard',
    finish: 'Terminer la configuration',
    alertsLater: 'Vous pourrez modifier ce choix plus tard dans les paramètres.',
    alertsOn: 'Les alertes sont activées.',
    alertsDenied: 'Les alertes sont bloquées. Vous pouvez les activer dans les paramètres du téléphone.',
    alertsDeniedWeb: 'Les alertes sont bloquées pour ce site. Vous pouvez les autoriser dans les paramètres du site de votre navigateur.',
    alertsUnsupported: 'Ce navigateur ne peut pas afficher d’alertes. Le minuteur reste visible à l’écran.',
  },
})
