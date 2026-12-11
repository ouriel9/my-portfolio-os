# GARMIN-2A requests

## Device fields of an imported activity are read-only in the form
- What: when an activity came from Garmin (`source` `health-connect` or `fit`, or an `hc:` / `fit:`
  key), the edit form shows start, duration, distance, heart rate and kcal read-only, with one line
  "Time, distance, heart rate and calories come from Garmin; a later import may update them." The
  lifter's own fields (type for a generic import, tennis variant / mode / result / score, effort,
  notes, treadmill segments) stay editable.
- Where: `src/features/activities/ActivityFormPage.tsx` (edit mode), its strings.
- Why: V3-SPEC §10.2 row 25 ("device fields read-only"); an edit there is overwritten by the next
  import's merge (§7.5 rule 3 keeps only the lifter's fields).
- Proposal: `const imported = isImported(activity)` (`@/core/importDedupe`); pass `readOnly` /
  `disabled` to those fields when `imported`; he: "הזמן, המרחק, הדופק והקלוריות מגיעים מ-Garmin; ייבוא
  מאוחר יותר עשוי לעדכן אותם." en as above.
- Status: applied in 3d05605 (`locked` in `ActivityFormPage` and `TypeFields`; `withoutDeviceFields` in `lib/draft.ts`; e2e in `imports.spec.ts`)

## Fold the import rows into "Watch and controls" once that group is rebuilt
- What: V3-SPEC §10.2 row 22 lists the Health Connect row, its status, the auto types and the FIT / ZIP
  row under Settings › "Watch and controls". Today they are their own group ("Import from Garmin")
  right after the watch group, mounted as `<GarminImportSection />` in `SettingsPage.tsx`.
- Where: `src/features/settings/components/WatchSection.tsx`, `SettingsPage.tsx`.
- Why: row 22 layout; the watch group belongs to the 2b lane.
- Proposal: inside the watch `ListGroup`, `const file = useFileImport()` and `<GarminImportRows
  input={file} />` (from `@/features/imports/components/GarminImportSection`, `useFileImport` from
  `@/features/imports/components/shared`), `{file.input}` after the group, the old-Android line
  (`isOldAndroid(status)` → `importStrings.oldAndroid`) as part of the group footer, and drop
  `<GarminImportSection />` from `SettingsPage.tsx`.
- Status: applied in 30a0707 (`WatchSection` renders `GarminImportRows`; `GarminImportSection` removed; e2e checks the rows sit in "שעון ושליטה")
