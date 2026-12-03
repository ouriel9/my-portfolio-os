/**
 * Fills `{name}` placeholders in a translated string with React nodes, so numbers
 * inside sentences still go through <Num>/<Weight>/<Duration>.
 *
 *   <Interp text={t.workoutMeta(8, 32)} values={{ ex: <Num value={8} />, sets: <Num value={32} /> }} />
 */
import { Fragment, type ReactNode } from 'react'

export function Interp({ text, values }: { text: string; values: Record<string, ReactNode> }) {
  const parts = text.split(/\{(\w+)\}/)
  return (
    <>
      {parts.map((part, i) => (i % 2 ? <Fragment key={i}>{values[part] ?? ''}</Fragment> : part))}
    </>
  )
}
