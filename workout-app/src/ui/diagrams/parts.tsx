/**
 * Shared pieces of the cue diagrams: the theme palette (CSS variables only, so dark / light
 * follow the theme), the <figure> frame with its caption, and caption text with its number
 * runs kept left-to-right.
 */
import { Fragment, type ReactNode } from 'react'
import { cn } from '@/ui/cn'

/** Theme tokens for SVG presentation attributes. One accent (the 3D highlight colour). */
export const C = {
  ink: 'var(--color-ink)',
  ink2: 'var(--color-ink-2)',
  ink3: 'var(--color-ink-3)',
  line: 'var(--color-line)',
  control: 'var(--color-control)',
  tonal: 'var(--color-tonal)',
  accent: 'var(--color-muscle)',
  /** Fill of "hollow" markers: the surface the diagram sits on (sheets set it to raised). */
  hole: 'var(--diagram-bg, var(--color-raised))',
} as const

/** Figure + caption. The drawing is the accessible image; the caption is visible text. */
export function DiagramFigure({
  children,
  caption,
  className,
}: {
  children: ReactNode
  caption?: ReactNode
  className?: string
}) {
  return (
    <figure className={cn('flex w-full min-w-0 flex-col items-center gap-2', className)}>
      {children}
      {caption ? <figcaption className="max-w-full text-center text-caption text-ink-2">{caption}</figcaption> : null}
    </figure>
  )
}

/** Number runs that must stay left-to-right in Hebrew: "75–90°", "1.5×", "8–10". */
const NUMBER_RUN = /\d+(?:[.,]\d+)?(?:\s?[–-]\s?\d+(?:[.,]\d+)?)?\s?[°×%]|\d+(?:[.,]\d+)?\s?[–-]\s?\d+(?:[.,]\d+)?/g

/** Caption text with its number runs isolated, so "משענת: 75–90°" never shows "90°–75". */
export function IsolatedText({ text }: { text: string }) {
  const out: ReactNode[] = []
  let last = 0
  for (const m of text.matchAll(NUMBER_RUN)) {
    const at = m.index ?? 0
    if (at > last) out.push(<Fragment key={`t${at}`}>{text.slice(last, at)}</Fragment>)
    out.push(
      <bdi key={`n${at}`} dir="ltr" className="whitespace-nowrap">
        {m[0]}
      </bdi>,
    )
    last = at + m[0].length
  }
  if (!out.length) return <>{text}</>
  if (last < text.length) out.push(<Fragment key="end">{text.slice(last)}</Fragment>)
  return <>{out}</>
}
