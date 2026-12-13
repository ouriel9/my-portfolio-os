/**
 * Section — a titled block on a screen. Rhythm: 32 px above a section, 12 px between
 * its heading and content (more space above a heading than below, T5/L2).
 *
 *   <Section title="השבוע" action={<Button variant="ghost" size="md">הכל</Button>}>
 *     …rows…
 *   </Section>
 *   <Section title="שיאים" description="5 השיאים האחרונים" gutter={false}><ListGroup>…</ListGroup></Section>
 *
 * `gutter` (default true) applies the 16 px side gutter to the content; turn it off for
 * full-bleed children such as ListGroup (which brings its own padding).
 */
import { useId, type ReactNode } from 'react'
import { cn } from './cn'

export interface SectionProps {
  title?: ReactNode
  description?: ReactNode
  /** Trailing element on the heading line (one ghost button / link). */
  action?: ReactNode
  gutter?: boolean
  className?: string
  children: ReactNode
}

export function Section({ title, description, action, gutter = true, className, children }: SectionProps) {
  const id = useId()
  return (
    <section aria-labelledby={title ? id : undefined} className={cn('mt-8 first:mt-2', className)}>
      {(title || action) && (
        // Large text: the action drops to its own line (end-aligned) instead of drawing over the title.
        <div className="mb-3 flex flex-wrap items-end justify-between gap-x-3 gap-y-1 px-4">
          <div className="min-w-0 max-w-full">
            {title && (
              <h2 id={id} className="text-title text-ink break-words">
                {title}
              </h2>
            )}
            {description && <p className="mt-0.5 text-caption text-ink-2">{description}</p>}
          </div>
          {action && <div className="-mb-2 -me-3 ms-auto max-w-full shrink-0">{action}</div>}
        </div>
      )}
      <div className={cn(gutter && 'px-4')}>{children}</div>
    </section>
  )
}
