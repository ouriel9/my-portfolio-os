/**
 * IconButton — icon-only button with a required accessible name and a ≥44 px hit area.
 *
 *   <IconButton label={t.close} icon={<XIcon />} />                       // ghost, 44
 *   <IconButton label="סט נוסף" icon={<PlusIcon weight="bold" />} variant="secondary" size="lg" />
 *   <IconButton label={t.back} icon={<BackIcon />} onClick={goBack} />   // directional → DirIcon
 *
 * `label` becomes aria-label (and the native tooltip on desktop). Keep icons at
 * the default size; the button sizes them (24 in md, 28 in lg).
 */
import { forwardRef, type ButtonHTMLAttributes, type ReactNode } from 'react'
import { cn } from './cn'

export interface IconButtonProps extends Omit<ButtonHTMLAttributes<HTMLButtonElement>, 'aria-label' | 'children'> {
  /** Accessible name. Required: icon-only buttons are invisible to screen readers otherwise. */
  label: string
  icon: ReactNode
  variant?: 'ghost' | 'secondary' | 'primary'
  /**
   * md = 44 × 44, lg = 56 × 56 (both grow with the text size).
   * sm = 44 × 44 fixed: dense chrome that must not grow at large text (e.g. a keypad header).
   */
  size?: 'sm' | 'md' | 'lg'
  /** Marks a toggle-style icon button as on (aria-pressed). */
  pressed?: boolean
}

const variants = {
  ghost: 'bg-transparent text-ink active:bg-press',
  secondary: 'bg-tonal text-ink active:bg-press',
  primary: 'bg-primary text-on-primary active:opacity-90',
} as const

export const IconButton = forwardRef<HTMLButtonElement, IconButtonProps>(function IconButton(
  { label, icon, variant = 'ghost', size = 'md', pressed, className, type = 'button', title, ...rest },
  ref,
) {
  return (
    <button
      ref={ref}
      type={type}
      aria-label={label}
      aria-pressed={pressed}
      title={title ?? label}
      className={cn(
        'press inline-grid shrink-0 place-items-center rounded-full disabled:opacity-40',
        size === 'sm'
          ? 'size-[44px] [&_svg]:size-[min(1.5rem,28px)]'
          : size === 'md'
            ? 'size-11 [&_svg]:size-6'
            : 'size-14 [&_svg]:size-7',
        variants[variant],
        className,
      )}
      {...rest}
    >
      {icon as ReactNode}
    </button>
  )
})
