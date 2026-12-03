/**
 * Switch — binary setting that applies immediately (Base UI Switch).
 * "On" uses the chalk primary fill (white light = on); off is a sunk track with a control border.
 * Thumb travel follows the reading direction (moves toward inline-end when on).
 *
 *   <Switch checked={s.autoStartRest} onCheckedChange={(v) => setSettings({ autoStartRest: v })} label="הפעלת טיימר אוטומטית" />
 *
 * Inside <ListRow switch={…}> the whole row is the hit target; standalone it extends to 44 px.
 */
import { Switch as BaseSwitch } from '@base-ui/react/switch'
import { select } from '@/native/haptics'
import { cn } from './cn'

export interface SwitchProps {
  checked: boolean
  onCheckedChange: (checked: boolean) => void
  /** Accessible name when there is no wrapping <label>. */
  label?: string
  disabled?: boolean
  id?: string
  className?: string
}

export function Switch({ checked, onCheckedChange, label, disabled, id, className }: SwitchProps) {
  return (
    <BaseSwitch.Root
      id={id}
      checked={checked}
      disabled={disabled}
      aria-label={label}
      onCheckedChange={(v) => {
        select()
        onCheckedChange(v)
      }}
      className={cn(
        'hit-44 relative inline-flex h-8 w-[3.25rem] shrink-0 items-center rounded-full border-2 p-0.5',
        'transition-colors duration-fast ease-spring',
        'border-control bg-sunk data-checked:border-primary data-checked:bg-primary',
        'data-disabled:opacity-40',
        className,
      )}
    >
      <BaseSwitch.Thumb
        className={cn(
          'block size-6 rounded-full bg-ink-3 transition-[translate,background-color] duration-fast ease-spring',
          'data-checked:bg-on-primary ltr:data-checked:translate-x-5 rtl:data-checked:-translate-x-5',
          'motion-reduce:transition-none',
        )}
      />
    </BaseSwitch.Root>
  )
}
