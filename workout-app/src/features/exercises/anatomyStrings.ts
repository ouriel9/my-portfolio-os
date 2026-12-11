import { defineStrings } from '@/i18n'

/**
 * Strings of the 3D viewer's anatomy views (V3-SPEC §10.3 rows 27–30). Hebrew is impersonal (D14).
 */
export const anatomyStrings = defineStrings({
  en: {
    modeLabel: 'Figure view',
    modes: { clay: 'Clay', muscles: 'Muscles', work: 'Work map' },
    legendLabel: 'Work map legend',
    levels: { 3: 'High', 2: 'Moderate', 1: 'Low' } as Record<1 | 2 | 3, string>,
    stabiliser: 'Stabiliser',
    hatchKey: 'Limited or contested evidence',
    notEmg: 'Relative effort in this exercise, not EMG',
    tapHint: 'Tap a muscle for details',
    listTitle: 'Muscles in this exercise',
    noMap: 'No cited work map for this exercise yet. The list shows its muscles.',
    evidence: { strong: 'Strong evidence', moderate: 'Moderate evidence', limited: 'Limited evidence' },
    contested: 'Contested',
    sources: 'Sources',
    deep: 'Deep muscle, shown on the surface',
    effort: 'Effort',
    notWorked: 'Not used in this exercise',
    side: { l: 'Left side', r: 'Right side' },
    opensExternally: '(opens in the browser)',
    close: 'Close',
  },
  he: {
    modeLabel: 'תצוגת הדמות',
    modes: { clay: 'חימר', muscles: 'שרירים', work: 'מפת עבודה' },
    legendLabel: 'מקרא מפת העבודה',
    levels: { 3: 'גבוה', 2: 'בינוני', 1: 'נמוך' },
    stabiliser: 'מייצב',
    hatchKey: 'ראיות מוגבלות או שנויות במחלוקת',
    notEmg: 'מאמץ יחסי בתרגיל הזה, לא מדידת EMG',
    tapHint: 'הקשה על שריר מציגה את פרטיו',
    listTitle: 'השרירים בתרגיל',
    noMap: 'עדיין אין לתרגיל הזה מפת עבודה מבוססת מקורות. ברשימה מופיעים השרירים שלו.',
    evidence: { strong: 'ראיות חזקות', moderate: 'ראיות בינוניות', limited: 'ראיות מוגבלות' },
    contested: 'שנוי במחלוקת',
    sources: 'מקורות',
    deep: 'שריר עמוק, מוצג על פני השטח',
    effort: 'מאמץ',
    notWorked: 'לא מופעל בתרגיל הזה',
    side: { l: 'צד שמאל', r: 'צד ימין' },
    opensExternally: '(נפתח בדפדפן)',
    close: 'סגירה',
  },
})
