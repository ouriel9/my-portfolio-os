/**
 * A bottom sheet with one NumberPad field: bodyweight, session duration, etc.
 * The pad's action key saves; an empty field saves the ghost value ("same as shown").
 * The key reads just "Save" (README copy rule for the NumberPad action key): the sheet title
 * names the object.
 */
import { useState, type ReactNode } from 'react'
import { parseDecimal } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { warning } from '@/native/haptics'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { Sheet } from '@/ui/Sheet'

export interface NumberSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: ReactNode
  description?: ReactNode
  /** Accessible name of the field. */
  label: string
  unit?: ReactNode
  /** Value when the sheet opens ('' = empty, shows the placeholder). */
  initial?: string
  /** Ghost value, saved when the field is left empty. */
  placeholder?: string
  step?: number
  allowDecimal?: boolean
  maxDecimals?: number
  maxIntegerDigits?: number
  /** Returns an error message for an invalid value. */
  validate?: (n: number) => string | null
  onSave: (n: number) => void
  /** Extra content under the pad (e.g. a "clear" ghost button). */
  children?: ReactNode
  /** false: no thousands separator (a year). */
  grouping?: boolean
}

export function NumberSheet({
  open,
  onOpenChange,
  title,
  description,
  label,
  unit,
  initial = '',
  placeholder,
  step,
  allowDecimal = true,
  maxDecimals = 2,
  maxIntegerDigits = 4,
  validate,
  onSave,
  children,
  grouping,
}: NumberSheetProps) {
  const c = useStrings(common)
  const [value, setValue] = useState(initial)
  const [error, setError] = useState<string | null>(null)
  const [wasOpen, setWasOpen] = useState(open)
  const [session, setSession] = useState(0)
  if (open !== wasOpen) {
    setWasOpen(open)
    if (open) {
      setValue(initial)
      setError(null)
      setSession((n) => n + 1)
    }
  }

  const save = () => {
    const n = parseDecimal(value) ?? (placeholder ? parseDecimal(placeholder) : null)
    const err = n == null ? (validate?.(Number.NaN) ?? '') : (validate?.(n) ?? null)
    if (n == null || err) {
      setError(err || null)
      warning()
      return
    }
    onSave(n)
    onOpenChange(false)
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={title} description={description}>
      <NumberPadDisplay
        value={value}
        placeholder={placeholder}
        unit={unit}
        label={label}
        grouping={grouping}
        active
        invalid={!!error}
        error={error}
      />
      <NumberPad
        className="mt-3"
        value={value}
        onValueChange={(v) => {
          setValue(v)
          setError(null)
        }}
        step={step}
        allowDecimal={allowDecimal}
        maxDecimals={maxDecimals}
        maxIntegerDigits={maxIntegerDigits}
        onDone={save}
        doneLabel={c.save}
        editKey={session}
        captureKeyboard={open}
      />
      {children}
    </Sheet>
  )
}
