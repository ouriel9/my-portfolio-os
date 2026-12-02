/**
 * DayTag — the workout letter in its plate colour: index 0 blue, 1 yellow, 2 green,
 * then neutral. A square chip (never a side stripe on a card). Latin letters in Hebrew too.
 *
 *   <DayTag index={0} label="A" />                 // 28 px chip
 *   <DayTag index={1} label="B" size="lg" />       // 40 px, Train screen
 *   <DayTag index={2} label="C" variant="dot" />   // ● C  inline in rows / history
 *   dayColorVar(1)  → 'var(--color-day-b)'         // charts, 3D, custom drawing
 */
import { cn } from './cn'

export type DayTone = 'a' | 'b' | 'c' | 'neutral'

export const dayTone = (index: number): DayTone => (index === 0 ? 'a' : index === 1 ? 'b' : index === 2 ? 'c' : 'neutral')

/** CSS colour for a workout index (neutral → ink-2). */
export const dayColorVar = (index: number) => {
  const t = dayTone(index)
  return t === 'neutral' ? 'var(--color-ink-2)' : `var(--color-day-${t})`
}

const fills: Record<DayTone, string> = {
  a: 'bg-day-a text-on-day-a',
  b: 'bg-day-b text-on-day-b',
  c: 'bg-day-c text-on-day-c',
  neutral: 'bg-tonal text-ink',
}
const dots: Record<DayTone, string> = {
  a: 'bg-day-a',
  b: 'bg-day-b',
  c: 'bg-day-c',
  neutral: 'bg-ink-3',
}

export interface DayTagProps {
  index: number
  label: string
  size?: 'sm' | 'md' | 'lg'
  variant?: 'chip' | 'dot'
  className?: string
}

export function DayTag({ index, label, size = 'md', variant = 'chip', className }: DayTagProps) {
  const tone = dayTone(index)
  if (variant === 'dot') {
    return (
      <span className={cn('inline-flex items-center gap-1.5 text-label text-ink', className)}>
        <span aria-hidden className={cn('size-2.5 shrink-0 rounded-full', dots[tone])} />
        <bdi>{label}</bdi>
      </span>
    )
  }
  return (
    <span
      className={cn(
        'inline-grid shrink-0 place-items-center rounded-sm font-bold font-condensed leading-none',
        size === 'sm' && 'h-5 min-w-5 px-1 text-caption',
        size === 'md' && 'h-7 min-w-7 px-1.5 text-label',
        size === 'lg' && 'h-10 min-w-10 px-2 text-title',
        fills[tone],
        className,
      )}
    >
      <bdi>{label}</bdi>
    </span>
  )
}
