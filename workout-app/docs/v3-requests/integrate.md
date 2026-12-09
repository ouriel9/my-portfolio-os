# Requests to the integrator

From FOCUS-APP (round W2, part 2: the workout screen and classic mode).

## The safety suite follows the v3 rest dock
- What: `e2e/safety.spec.ts` "rest timer: −15 / +15 / skip" and "no rest before a drop set; the rest
  after it runs out and says so" use the v3 dock:
  1. the pills are named by their visible words: `dock.getByRole('button', { name: 'פחות 15 שנ׳' })`
     and `dock.getByRole('button', { name: 'עוד 30 שנ׳' })`; "+" now adds 30 s (expect `>= lowered + 28`);
  2. skip keeps its name `דילוג על המנוחה` (it moved to the label row);
  3. at 0 the dock does not leave: it turns green (`[data-rest-over]`) with "עכשיו · סט 3 · …" and
     "0:42 מאז סוף המנוחה" until the next set is ticked or its × ("סגירה") is pressed. Replace
     `expect(dock.getByText('המנוחה הסתיימה')).toBeVisible()` / `expect(dock).toBeHidden()` with
     `await expect(dock).toHaveAttribute('data-rest-over', 'true', { timeout: 25_000 })` and
     `await expect(dock.locator('[data-rest-late]')).toContainText('מאז סוף המנוחה')`.
- Where: `e2e/safety.spec.ts` (not a FOCUS-APP path).
- Why: V3-WORKOUT-UX §3.11 ("they use the same פחות 15 שנ׳ / עוד 30 שנ׳ words; at 0 they turn green
  with 'עכשיו · סט 3' and the late line, instead of disappearing"), committed in e351597.
- Status: applied in b3e3864
