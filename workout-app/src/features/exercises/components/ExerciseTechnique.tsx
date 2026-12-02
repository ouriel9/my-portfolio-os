/**
 * CONTRACT (owned by the exercises module): technique panel for one exercise —
 * the 3D demo viewer (lazy) + setup / execution / cues / mistakes / notes.
 * `compact` is used inside the workout screen's sheet (shorter viewer, cues first).
 * Placeholder until implemented.
 */
export function ExerciseTechnique({ exerciseId, compact }: { exerciseId: string; compact?: boolean }) {
  return <div data-exercise={exerciseId} data-compact={compact ? '' : undefined} />
}
