/**
 * Button — the single button family (K3).
 *
 *   <Button onClick={start}>התחלת אימון B</Button>                    // primary, md (44)
 *   <Button size="lg" block icon={<CheckIcon weight="bold" />}>שמירת סט</Button>
 *   <Button variant="secondary">הוספת סט</Button>
 *   <Button variant="ghost" iconEnd={<ForwardIcon size={20} />}>כל ההיסטוריה</Button>
 *   <Button variant="destructive">מחיקת תוכנית</Button>
 *   <Button loading>…</Button>
 *
 * Variants
 *  - primary      chalk-white fill. ONE per screen, in the bottom 40 % of the screen.
 *  - secondary    tonal fill (ink at 10 %). Everyday actions.
 *  - ghost        text only, pressed tint. Tertiary/inline actions.
 *  - destructive  red text only. Always names the object ("מחיקת אימון B").
 * Sizes: lg = 56 (logging path, sheet footers), md = 44 (everything else). These are
 * MINIMUM heights: at large text sizes a label that no longer fits wraps onto a
 * second line and the button grows (never "Start work…").
 * Copy: verb + object, 1–4 words; Hebrew uses verbal nouns (התחלת…, שמירת…, מחיקת…).
 */
import { forwardRef, type ButtonHTMLAttributes, type ReactNode } from 'react'
import { cn } from './cn'

export type ButtonVariant = 'primary' | 'secondary' | 'ghost' | 'destructive'
export type ButtonSize = 'lg' | 'md'

export interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant
  size?: ButtonSize
  /** Stretch to the container width. */
  block?: boolean
  /** Shows a spinner in place of the content, keeps the width, sets aria-busy and blocks clicks. */
  loading?: boolean
  /** Leading icon (inline-start). Use weight="bold" next to the 600-weight label. */
  icon?: ReactNode
  /** Trailing icon (inline-end), e.g. <ForwardIcon />. */
  iconEnd?: ReactNode
}

const base =
  'press relative inline-flex max-w-full shrink-0 items-center justify-center gap-2 rounded-md text-center ' +
  'font-semibold outline-offset-2 disabled:opacity-40 aria-disabled:opacity-40'

const variants: Record<ButtonVariant, string> = {
  primary: 'bg-primary text-on-primary active:opacity-90',
  secondary: 'bg-tonal text-ink active:bg-press',
  ghost: 'bg-transparent text-ink active:bg-press',
  destructive: 'bg-transparent text-danger active:bg-press',
}

const sizes: Record<ButtonSize, string> = {
  lg: 'min-h-14 px-6 py-2 text-body [&_svg]:size-6 [&_svg]:shrink-0',
  md: 'min-h-11 px-4 py-1.5 text-label [&_svg]:size-5 [&_svg]:shrink-0',
}

/** Class string for non-button elements that must look like a Button (e.g. a wouter <Link>). */
export function buttonClass({
  variant = 'primary',
  size = 'md',
  block,
  className,
}: { variant?: ButtonVariant; size?: ButtonSize; block?: boolean; className?: string } = {}) {
  return cn(base, variants[variant], sizes[size], block && 'w-full', className)
}

export const Button = forwardRef<HTMLButtonElement, ButtonProps>(function Button(
  { variant = 'primary', size = 'md', block, loading, icon, iconEnd, className, children, disabled, onClick, type = 'button', ...rest },
  ref,
) {
  return (
    <button
      ref={ref}
      type={type}
      disabled={disabled}
      aria-busy={loading || undefined}
      onClick={loading ? undefined : onClick}
      className={buttonClass({ variant, size, block, className })}
      {...rest}
    >
      <span className={cn('inline-flex min-w-0 items-center gap-2', loading && 'invisible')}>
        {icon}
        {children != null && <span className="min-w-0 text-balance break-words">{children}</span>}
        {iconEnd}
      </span>
      {loading && (
        <span className="absolute inset-0 grid place-items-center" aria-hidden>
          <Spinner />
        </span>
      )}
    </button>
  )
})

/** Small indeterminate spinner for in-button loading. Static ring under reduced motion. */
export function Spinner({ className }: { className?: string }) {
  return (
    <svg
      viewBox="0 0 24 24"
      className={cn('size-5 motion-safe:animate-[forma-spin_0.8s_linear_infinite]', className)}
      fill="none"
      aria-hidden
    >
      <circle cx="12" cy="12" r="9" stroke="currentColor" strokeOpacity="0.25" strokeWidth="2.5" />
      <path d="M21 12a9 9 0 0 0-9-9" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" />
    </svg>
  )
}
