/**
 * CONTRACT (owned by the exercises module): bottom-sheet exercise picker with
 * search (he/en + aliases), group/equipment filters, recent exercises first,
 * "create custom exercise" entry. Used by the workout screen (add / replace)
 * and the program editor (add). Placeholder until implemented.
 */
export interface ExercisePickerSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  onPick: (exerciseId: string) => void
  title?: string
  /** Ids to hide (already in the workout). */
  excludeIds?: string[]
  /** Show these first under "Alternatives" (e.g. when replacing). */
  suggestedIds?: string[]
}
export function ExercisePickerSheet(_props: ExercisePickerSheetProps) {
  return null
}
