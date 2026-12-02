/**
 * CONTRACT (owned by the tools module): bottom sheet showing how to load a bar
 * for `targetKg` (per side, IWF colours + numbers, bar weight from settings,
 * nearest under/over when not exact). Opened from the workout weight entry.
 * Placeholder until implemented.
 */
export interface PlateCalculatorSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  targetKg: number | null
}
export function PlateCalculatorSheet(_props: PlateCalculatorSheetProps) {
  return null
}
