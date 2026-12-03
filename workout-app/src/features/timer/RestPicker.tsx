/**
 * The one rest-time editor: a stepper in 15 s steps and presets (1:00 … 3:00) under it. Used by
 * the workout's rest sheet and Settings › Default rest (and meant for the program slot sheet), so
 * the same value is edited the same way everywhere.
 *
 *   <RestPicker label="מנוחה" value={sec} onValueChange={setSec} offLabel="כבויה" />   // 0 = off
 *   <RestPicker label="מנוחת ברירת מחדל" value={sec} onValueChange={setSec} min={30} max={300} size="md" />
 */
import { formatClock } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Stepper } from '@/ui/Stepper'
import { cn } from '@/ui/cn'

export const REST_STEP_SEC = 15
export const REST_PRESETS_SEC = [60, 90, 120, 150, 180] as const

export interface RestPickerProps {
  value: number
  onValueChange: (seconds: number) => void
  /** Accessible name of the stepper and the presets. */
  label: string
  min?: number
  max?: number
  /** Shown for 0 when `min` is 0 ("Off"). */
  offLabel?: string
  size?: 'lg' | 'md'
  className?: string
}

export function RestPicker({ value, onValueChange, label, min = 0, max = 600, offLabel, size = 'lg', className }: RestPickerProps) {
  const presets = REST_PRESETS_SEC.filter((p) => p >= min && p <= max)
  const preset = presets.find((p) => p === value)
  const clamp = (v: number) => Math.max(min, Math.min(max, v))
  return (
    <div className={cn('flex flex-col', size === 'lg' ? 'gap-4' : 'gap-3', className)}>
      <Stepper
        label={label}
        value={value}
        onValueChange={(v) => onValueChange(clamp(v))}
        step={REST_STEP_SEC}
        min={min}
        max={max}
        size={size}
        format={(v) => (v > 0 || !offLabel ? formatClock(v) : offLabel)}
      />
      {presets.length > 0 && (
        <SegmentedControl
          label={label}
          value={preset != null ? String(preset) : ''}
          onValueChange={(v) => onValueChange(clamp(Number(v)))}
          options={presets.map((p) => ({ value: String(p), label: <Num value={formatClock(p)} /> }))}
        />
      )}
    </div>
  )
}
