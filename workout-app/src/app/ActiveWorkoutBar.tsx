/**
 * ActiveWorkoutBar — docked above the tab bar while a workout is in progress
 * (resume + rest countdown). Placeholder: the workout module owns the implementation.
 *
 * Contract for the implementer:
 *  - Render null when there is no active session.
 *  - Height 56 (one row), full width, bg-surface with a top hairline (border-t border-line).
 *  - It sits inside AppShell's fixed bottom container; AppShell measures it, so
 *    `pb-shell` on pages and the toast/sheet offsets stay correct automatically.
 *  - Not shown on /workout (AppShell hides the whole bottom bar there).
 */
export function ActiveWorkoutBar() {
  return null
}
