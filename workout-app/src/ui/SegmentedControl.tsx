/**
 * SegmentedControl — one choice out of 2–5 (A/B/C switcher, kg/lb, chart metric, range).
 * Base UI ToggleGroup + a sliding pill (motion layoutId, moderate spring). RTL-correct:
 * segments follow the reading direction, arrow keys follow DirectionProvider.
 *
 *   <SegmentedControl
 *     label="יחידות"
 *     value={units}
 *     onValueChange={setUnits}
 *     options={[{ value: 'kg', label: 'ק״ג' }, { value: 'lb', label: 'ליב׳' }]}
 *   />
 *
 * Selection changes colour only (no weight change → no reflow, T8). For more than
 * 5 options, or long labels, use a Sheet with a ListGroup instead.
 */
import { useId, type ReactNode } from 'react'
import { Toggle } from '@base-ui/react/toggle'
import { ToggleGroup } from '@base-ui/react/toggle-group'
import { select } from '@/native/haptics'
import { cn } from './cn'
import { LayoutGroup, m, spring } from './motion'

export interface SegmentOption<V extends string = string> {
  value: V
  label: ReactNode
  /** Optional icon shown before the label (or alone, then `ariaLabel` is required). */
  icon?: ReactNode
  ariaLabel?: string
  disabled?: boolean
}

export interface SegmentedControlProps<V extends string = string> {
  value: V
  onValueChange: (value: V) => void
  options: SegmentOption<V>[]
  /** Accessible name of the group. */
  label: string
  /** md = 44 (default), lg = 56 (logging path). */
  size?: 'md' | 'lg'
  /** Stretch to the container width (default true). */
  block?: boolean
  disabled?: boolean
  className?: string
}

export function SegmentedControl<V extends string = string>({
  value,
  onValueChange,
  options,
  label,
  size = 'md',
  block = true,
  disabled,
  className,
}: SegmentedControlProps<V>) {
  const id = useId()
  return (
    <LayoutGroup id={id}>
      <ToggleGroup
        aria-label={label}
        value={[value]}
        disabled={disabled}
        onValueChange={(group) => {
          const next = group[0] as V | undefined
          if (next && next !== value) {
            select()
            onValueChange(next)
          }
        }}
        className={cn(
          'grid auto-cols-fr grid-flow-col rounded-lg bg-sunk',
          block ? 'w-full' : 'w-fit',
          disabled && 'opacity-40',
          className,
        )}
      >
        {options.map((o) => {
          const selected = o.value === value
          return (
            <Toggle
              key={o.value}
              value={o.value}
              disabled={o.disabled}
              aria-label={o.ariaLabel}
              className={cn(
                'relative flex min-w-0 items-center justify-center gap-1.5 rounded-lg px-2.5 outline-offset-[-2px]',
                'text-label transition-colors duration-fast select-none',
                'data-disabled:opacity-40',
                size === 'md' ? 'h-11' : 'h-14',
                selected ? 'text-ink' : 'text-ink-2 active:text-ink',
              )}
            >
              {selected && (
                <m.span
                  layoutId="segment-pill"
                  transition={spring.moderate}
                  aria-hidden
                  className="absolute inset-1 rounded-md bg-pill light:ring-1 light:ring-line"
                />
              )}
              {o.icon && <span className="relative inline-flex [&_svg]:size-5">{o.icon}</span>}
              {o.label != null && <span className="relative truncate">{o.label}</span>}
            </Toggle>
          )
        })}
      </ToggleGroup>
    </LayoutGroup>
  )
}
