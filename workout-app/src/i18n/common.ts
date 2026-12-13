import { defineStrings } from './index'

/**
 * Strings shared across features (units, generic actions, muscle names…).
 *
 * Glossary (W5: one word per concept, on every screen). When a feature needs one of these
 * concepts, use the word from here instead of its own copy:
 *  - set kinds: `setKinds` everywhere there is room (rows, sheets, badges' accessible names);
 *    `setKindsCompact` only where four of them share one row (segmented controls). The compact
 *    form is the same word with "set" dropped, never a different word ("Warm-up", not "Warm");
 *  - `technique`: the exercise's how-to (menu row, tab, sheet title). Not "Form";
 *  - `bodyweight`: one word in English, "משקל גוף" in Hebrew.
 */
export const common = defineStrings({
  en: {
    kg: 'kg',
    lb: 'lb',
    reps: 'reps',
    sets: 'sets',
    set: 'Set',
    save: 'Save',
    cancel: 'Cancel',
    delete: 'Delete',
    undo: 'Undo',
    done: 'Done',
    edit: 'Edit',
    close: 'Close',
    back: 'Back',
    add: 'Add',
    search: 'Search',
    more: 'More',
    confirm: 'Confirm',
    deleted: 'Deleted',
    bodyweight: 'Bodyweight',
    perHand: 'per hand',
    min: 'min',
    /** A duration under a minute (Duration format="minutes"). */
    underMinute: 'under a minute',
    sec: 'sec',
    nav: { train: 'Train', history: 'History', progress: 'Progress', exercises: 'Exercises' },
    groups: { chest: 'Chest', back: 'Back', shoulders: 'Shoulders', arms: 'Arms', legs: 'Legs', core: 'Core', mobility: 'Mobility' },
    muscles: {
      chest: 'Chest', 'upper-chest': 'Upper chest', 'front-delts': 'Front delts', 'side-delts': 'Side delts',
      'rear-delts': 'Rear delts', triceps: 'Triceps', biceps: 'Biceps', brachialis: 'Brachialis', forearms: 'Forearms',
      lats: 'Lats', 'upper-back': 'Upper back', traps: 'Traps', 'lower-back': 'Lower back', abs: 'Abs',
      obliques: 'Obliques', glutes: 'Glutes', abductors: 'Abductors', adductors: 'Adductors', quads: 'Quads',
      hamstrings: 'Hamstrings', calves: 'Calves', 'hip-flexors': 'Hip flexors',
    },
    equipment: {
      barbell: 'Barbell', dumbbell: 'Dumbbell', cable: 'Cable', machine: 'Machine', bodyweight: 'Bodyweight',
      'ez-bar': 'EZ bar', smith: 'Smith machine', other: 'Other',
    },
    setKinds: { warmup: 'Warm-up', normal: 'Working', drop: 'Drop set', failure: 'To failure' },
    setKindsCompact: { warmup: 'Warm-up', normal: 'Working', drop: 'Drop', failure: 'Failure' },
    setKindShort: { warmup: 'W', normal: '', drop: 'D', failure: 'F' },
    technique: 'Technique',
  },
  he: {
    kg: 'ק״ג',
    lb: 'ליב׳',
    reps: 'חזרות',
    sets: 'סטים',
    set: 'סט',
    save: 'שמירה',
    cancel: 'ביטול',
    delete: 'מחיקה',
    undo: 'ביטול פעולה',
    done: 'סיום',
    edit: 'עריכה',
    close: 'סגירה',
    back: 'חזרה',
    add: 'הוספה',
    search: 'חיפוש',
    more: 'עוד',
    confirm: 'אישור',
    deleted: 'נמחק',
    bodyweight: 'משקל גוף',
    perHand: 'לכל יד',
    min: 'דק׳',
    underMinute: 'פחות מדקה',
    sec: 'שנ׳',
    nav: { train: 'אימון', history: 'היסטוריה', progress: 'התקדמות', exercises: 'תרגילים' },
    groups: { chest: 'חזה', back: 'גב', shoulders: 'כתפיים', arms: 'ידיים', legs: 'רגליים', core: 'בטן', mobility: 'ניידות' },
    muscles: {
      chest: 'חזה', 'upper-chest': 'חזה עליון', 'front-delts': 'כתף קדמית', 'side-delts': 'כתף אמצעית',
      'rear-delts': 'כתף אחורית', triceps: 'יד אחורית', biceps: 'יד קדמית', brachialis: 'ברכיאליס', forearms: 'אמות',
      lats: 'רחב גבי', 'upper-back': 'גב עליון', traps: 'טרפזים', 'lower-back': 'גב תחתון', abs: 'בטן',
      obliques: 'אלכסוניים', glutes: 'ישבן', abductors: 'מרחיקים', adductors: 'מקרבים', quads: 'ארבע ראשי',
      hamstrings: 'המסטרינג', calves: 'תאומים', 'hip-flexors': 'כופפי ירך',
    },
    equipment: {
      barbell: 'מוט', dumbbell: 'משקולות יד', cable: 'כבל', machine: 'מכונה', bodyweight: 'משקל גוף',
      'ez-bar': 'מוט EZ', smith: 'סמית׳', other: 'אחר',
    },
    setKinds: { warmup: 'חימום', normal: 'סט עבודה', drop: 'דרופ סט', failure: 'עד כשל' },
    setKindsCompact: { warmup: 'חימום', normal: 'עבודה', drop: 'דרופ', failure: 'כשל' },
    setKindShort: { warmup: 'ח', normal: '', drop: 'ד', failure: 'כ' },
    technique: 'טכניקה',
  },
})
