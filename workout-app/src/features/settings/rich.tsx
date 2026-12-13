import { Fragment, type ReactNode } from 'react'

/**
 * Fill `{slot}` placeholders in a translated template with React nodes, so a
 * sentence can carry <Num>/<bdi> runs without string concatenation:
 *
 *   fill('{sets} sets · {size}', { sets: <Num value={1234} />, size: <Num value={1.2} unit="MB" /> })
 *
 * Unknown slots are left as typed.
 */
export function fill(template: string, values: Record<string, ReactNode>): ReactNode[] {
  return template.split(/(\{\w+\})/).map((part, i) => {
    const m = /^\{(\w+)\}$/.exec(part)
    if (m && m[1] in values) return <Fragment key={i}>{values[m[1]]}</Fragment>
    return part
  })
}
