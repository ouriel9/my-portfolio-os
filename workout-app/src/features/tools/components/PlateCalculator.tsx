/**
 * Plate calculator building blocks, composed by the /tools/plates page (pad docked
 * above the tab bar) and PlateCalculatorSheet (pad in the sheet footer).
 */
import { useMemo, useState } from 'react'
import { formatNumber, parseDecimal } from '@/core/units'
import { useStrings } from '@/i18n'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { useUnitLabel } from '@/ui/units'
import { usePlateSetup } from '../hooks'
import { calcPlates } from '../plates'
import { toolStrings } from '../strings'
import { BarSwitch, PlateResults } from './PlateResults'

export function usePlateCalc(initial: string, onChange?: (value: string) => void) {
  const setup = usePlateSetup()
  const [value, setValueState] = useState(initial)
  const [editing, setEditingState] = useState(initial === '')
  const [editKey, setEditKey] = useState(0)
  const [barOverride, setBar] = useState<number | null>(null)
  const bar = barOverride ?? setup.bar
  const target = parseDecimal(value)
  const calc = useMemo(() => calcPlates(target, { bar, plates: setup.plates }), [target, bar, setup.plates])

  const setValue = (v: string) => {
    setValueState(v)
    onChange?.(v)
  }
  const setEditing = (on: boolean) => {
    if (on && !editing) setEditKey((k) => k + 1)
    setEditingState(on)
  }
  return { setup, value, setValue, editing, setEditing, editKey, bar, setBar, calc }
}

export type PlateCalcState = ReturnType<typeof usePlateCalc>

/** Target weight field (tap to edit on the pad). */
export function TargetField({
  state,
  inSheet,
  fieldRef,
}: {
  state: PlateCalcState
  inSheet?: boolean
  /** The field's box (the docked pad checks whether it is in sight). */
  fieldRef?: (el: HTMLDivElement | null) => void
}) {
  const t = useStrings(toolStrings)
  const unit = useUnitLabel()
  return (
    <div ref={fieldRef} className="flex flex-col gap-2">
      <span className="text-label text-ink-2">{t.target}</span>
      <NumberPadDisplay
        label={t.target}
        value={state.value}
        unit={state.value ? unit : undefined}
        active={state.editing}
        onClick={() => state.setEditing(true)}
        // On a sheet (raised) the surface fill disappears in light mode: recess the field instead.
        className={inSheet ? '[&>button]:bg-sunk' : undefined}
      />
    </div>
  )
}

export function PlatePad({ state }: { state: PlateCalcState }) {
  const t = useStrings(toolStrings)
  return (
    <NumberPad
      value={state.value}
      onValueChange={state.setValue}
      step={state.setup.step}
      maxDecimals={2}
      onDone={() => state.setEditing(false)}
      doneLabel={t.done}
      editKey={state.editKey}
      captureKeyboard={state.editing}
    />
  )
}

/** Bar switch + diagram + per-side list + total check. */
export function PlateCalcBody({ state }: { state: PlateCalcState }) {
  return (
    <>
      <BarSwitch
        className="mt-4"
        units={state.setup.units}
        value={state.bar}
        settingsBar={state.setup.bar}
        onChange={state.setBar}
      />
      <PlateResults
        className="mt-6"
        calc={state.calc}
        units={state.setup.units}
        onPickTarget={(v) => {
          state.setValue(formatNumber(v))
          state.setEditing(false)
        }}
      />
    </>
  )
}
