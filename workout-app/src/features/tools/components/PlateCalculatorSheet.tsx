/**
 * CONTRACT (owned by the tools module): bottom sheet showing how to load a bar
 * for `targetKg` (per side, IWF colours + numbers, bar weight from settings,
 * nearest under/over when not exact). Opened from the workout weight entry.
 *
 *   <PlateCalculatorSheet open={open} onOpenChange={setOpen} targetKg={set.weightKg ?? ghostKg} />
 *
 * The target opens in the user's units; tapping it edits it on a NumberPad pinned
 * in the sheet footer. The bar switch only affects this calculation.
 */
import { useState } from 'react'
import { formatNumber, roundTo, toDisplay } from '@/core/units'
import { useStrings } from '@/i18n'
import { Sheet } from '@/ui/Sheet'
import { useUnits } from '@/ui/units'
import { toolStrings } from '../strings'
import { PlateCalcBody, PlatePad, TargetField, usePlateCalc } from './PlateCalculator'

export interface PlateCalculatorSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  targetKg: number | null
}

export function PlateCalculatorSheet({ open, onOpenChange, targetKg }: PlateCalculatorSheetProps) {
  const t = useStrings(toolStrings)
  const units = useUnits()
  // Fresh state every time the sheet opens (the target may have changed in between).
  const [session, setSession] = useState(0)
  const [wasOpen, setWasOpen] = useState(open)
  if (open !== wasOpen) {
    setWasOpen(open)
    if (open) setSession(session + 1)
  }
  const initial = targetKg != null && targetKg > 0 ? formatNumber(roundTo(toDisplay(targetKg, units), 0.01)) : ''
  return <SheetBody key={session} open={open} onOpenChange={onOpenChange} initial={initial} title={t.sheetTitle} />
}

function SheetBody({
  open,
  onOpenChange,
  initial,
  title,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  initial: string
  title: string
}) {
  const state = usePlateCalc(initial)
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={title}
      footer={state.editing ? <PlatePad state={state} /> : undefined}
    >
      <TargetField state={state} inSheet />
      <PlateCalcBody state={state} />
    </Sheet>
  )
}
