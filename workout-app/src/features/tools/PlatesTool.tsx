import { useState } from 'react'
import { useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { SlidersHorizontalIcon } from '@/ui/icons'
import { PageHeader } from '@/ui/PageHeader'
import { Sheet } from '@/ui/Sheet'
import { useUnitLabel, useUnits } from '@/ui/units'
import { DockedPad } from './components/DockedPad'
import { PlateCalcBody, PlatePad, TargetField, usePlateCalc } from './components/PlateCalculator'
import { BarAndPlatesGroup } from './components/PlateSettings'
import { useToolMemory } from './hooks'
import { plateSettingsStrings, toolStrings } from './strings'

/** /tools/plates — target on top, answer below, keypad in the thumb zone. */
export function PlatesTool() {
  const t = useStrings(toolStrings)
  const ps = useStrings(plateSettingsStrings)
  const units = useUnits()
  const [mem, setMem] = useToolMemory('plates', units, { target: '' })
  const state = usePlateCalc(mem.target, (v) => setMem({ target: v }))
  const [editPlates, setEditPlates] = useState(false)
  const [field, setField] = useState<HTMLDivElement | null>(null)
  const unit = useUnitLabel()

  return (
    <>
      <PageHeader title={t.plates} back="/tools" />
      <div className="flex flex-col px-4">
        <TargetField state={state} fieldRef={setField} />
        <PlateCalcBody state={state} />
        <div className="mt-6 flex flex-wrap items-center justify-between gap-x-3 border-t border-line pt-3">
          <p className="text-caption text-ink-2">{t.platesFromSettings}</p>
          <Button
            variant="ghost"
            className="-me-3 shrink-0"
            icon={<SlidersHorizontalIcon />}
            onClick={() => {
              state.setEditing(false)
              setEditPlates(true)
            }}
          >
            {t.editPlates}
          </Button>
        </div>
      </div>
      <DockedPad
        open={state.editing}
        onClose={() => state.setEditing(false)}
        field={field}
        echo={{ label: t.target, value: state.value, unit }}
      >
        <PlatePad state={state} />
      </DockedPad>
      <Sheet open={editPlates} onOpenChange={setEditPlates} title={ps.title}>
        <BarAndPlatesGroup className="-mx-4" />
      </Sheet>
    </>
  )
}
