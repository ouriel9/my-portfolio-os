import { Fragment, type ReactNode } from 'react'

/**
 * Render a `{slot}` template with React nodes, so numbers stay bidi-isolated
 * <Num>/<Weight> islands inside Hebrew sentences ("ל־{range} חזרות").
 */
export function tpl(template: string, parts: Record<string, ReactNode>): ReactNode {
  const out: ReactNode[] = []
  const re = /\{(\w+)\}/g
  let last = 0
  let m: RegExpExecArray | null
  let i = 0
  while ((m = re.exec(template))) {
    if (m.index > last) out.push(template.slice(last, m.index))
    out.push(<Fragment key={i++}>{parts[m[1]] ?? m[0]}</Fragment>)
    last = m.index + m[0].length
  }
  if (last < template.length) out.push(template.slice(last))
  return out
}

/** Plain-text version (toasts, notifications, aria-labels). */
export function tplText(template: string, parts: Record<string, string | number>): string {
  return template.replace(/\{(\w+)\}/g, (all, k: string) => (k in parts ? String(parts[k]) : all))
}
