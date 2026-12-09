import { defineStrings } from '@/i18n'

/**
 * v3 (Garmin 2b): a workout's heart rate and device calories in History (V3-SPEC §10.2 rows 20, 21).
 * Hebrew: impersonal, gender-neutral (D14).
 */
export const hrStrings = defineStrings({
  en: {
    title: 'Heart rate',
    avgMax: 'Avg {avg} · max {max}',
    bpm: 'bpm',
    zonesTitle: 'Time in zones',
    zone: (z: number) => `Zone ${z}`,
    noZones: 'Zones need a maximum heart rate or a birth year in the profile.',
    setName: '{name} · set {n}',
    setWarmup: '{name} · warm-up',
    setPeak: 'Set peak {peak}',
    setAfter: 'after 1 min {after}',
    setAfterNone: 'after 1 min –',
    hint: 'Tap a set mark for its peak and the heart rate a minute later.',
    chartA11y: (avg: number, max: number, sets: number) =>
      `Heart-rate chart: average ${avg}, maximum ${max}, ${sets} sets marked. The arrow keys move between the sets.`,
    sourceWatch: 'From the watch: Spotter on the Garmin',
    sourceHealthConnect: 'From Garmin Connect via Health Connect',
    sourceFit: 'From a FIT file',
    rowHr: (bpm: number) => `average heart rate ${bpm}`,
    // The energy sheet (source first, decision 17).
    kcalGarmin: 'Garmin (resting removed)',
    kcalGarminActive: 'Garmin (active)',
    kcalRaw: 'Garmin, resting included',
    kcalEstimate: 'Estimate',
    kcalGarminNote: "Garmin's number includes resting energy. The app takes it off (bodyweight × recorded hours), so it compares with the estimate.",
    energyDeviceTitle: 'Calories',
    energyOpenDevice: 'Calories, details',
    kcal: 'kcal',
  },
  he: {
    title: 'דופק',
    avgMax: 'ממוצע {avg} · מרבי {max}',
    bpm: 'פעימות לדקה',
    zonesTitle: 'זמן באזורים',
    zone: (z: number) => `אזור ${z}`,
    noZones: 'אזורי דופק דורשים דופק מרבי או שנת לידה בפרופיל.',
    setName: '{name} · סט {n}',
    setWarmup: '{name} · חימום',
    setPeak: 'שיא בסט {peak}',
    setAfter: 'אחרי דקה {after}',
    setAfterNone: 'אחרי דקה –',
    hint: 'נגיעה בסימון של סט מציגה את השיא שלו ואת הדופק דקה אחריו.',
    chartA11y: (avg: number, max: number, sets: number) => `גרף דופק: ממוצע ${avg}, מרבי ${max}, ${sets} סטים מסומנים. מקשי החצים עוברים בין הסטים.`,
    sourceWatch: 'מהשעון: ספוטר ב-Garmin',
    sourceHealthConnect: 'מ-Garmin Connect דרך Health Connect',
    sourceFit: 'מקובץ FIT',
    rowHr: (bpm: number) => `דופק ממוצע ${bpm}`,
    kcalGarmin: 'Garmin (בלי מנוחה)',
    kcalGarminActive: 'Garmin (פעילות)',
    kcalRaw: 'Garmin, כולל מנוחה',
    kcalEstimate: 'הערכה',
    kcalGarminNote: 'המספר של Garmin כולל אנרגיית מנוחה. האפליקציה מורידה אותה (משקל גוף × שעות ההקלטה), כדי שאפשר יהיה להשוות אותו להערכה.',
    energyDeviceTitle: 'קלוריות',
    energyOpenDevice: 'קלוריות, פרטים',
    kcal: 'קק״ל',
  },
})
