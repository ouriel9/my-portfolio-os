/**
 * One way to write a set and a prescription, on every screen (the workout's "Previous" column,
 * History, the exercise page, the summary, the program editor, Train):
 *
 *   a logged set   weight first: "80 × 9"; added load "+10 × 8"; assistance "−20 × 6";
 *                  bodyweight only: the reps, "12"
 *   a prescription the reps first, then the sets: "10–15 × 4" (what each set is, then how many)
 *
 * Plain strings without a unit. The caller shows them as one LTR isolate (`<bdi dir="ltr">`, or
 * `<Num>` without a unit), so "80 × 9" reads the same in Hebrew and English and never turns into
 * "9 × 80" inside a right-to-left row.
 */
import type { WorkoutSet } from './types'

/** "80 × 9" / "+10 × 8" / "−20 × 6" / "12". `weight` formats kg in the user's unit, without the unit. */
export function loadRepsText(
  kg: number | null | undefined,
  reps: number | null | undefined,
  weight: (kg: number) => string,
  bodyweight = false,
): string {
  const w = kg ?? 0
  const r = reps ?? '–'
  if (bodyweight && !w) return String(r)
  return `${w < 0 ? '−' : bodyweight ? '+' : ''}${weight(Math.abs(w))} × ${r}`
}

/** A logged set, weight first (see loadRepsText). */
export function setText(s: Pick<WorkoutSet, 'weightKg' | 'reps'>, weight: (kg: number) => string, bodyweight = false): string {
  return loadRepsText(s.weightKg, s.reps, weight, bodyweight)
}

/** "10–15", or "8" when the range is one number. */
export function repRangeText(repMin: number, repMax: number): string {
  return repMin === repMax ? `${repMin}` : `${repMin}–${repMax}`
}

/** A prescription, reps first: "10–15 × 4" (4 sets of 10–15). */
export function schemeText(sets: number, repMin: number, repMax: number): string {
  return `${repRangeText(repMin, repMax)} × ${sets}`
}
