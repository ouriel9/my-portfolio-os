/**
 * Renders authored text with number runs isolated left-to-right, so "45°",
 * "15–20°", "1.5×", "60%" and "8–10" never flip inside Hebrew sentences ("°45", "10–8")
 * and a range never breaks across lines at its dash.
 */
import { Fragment } from 'react'
import { splitNumberRuns } from '../text'

export function BidiText({ text }: { text: string }) {
  const parts = splitNumberRuns(text)
  if (parts.length === 1 && !parts[0].num) return <>{text}</>
  return (
    <>
      {parts.map((p, i) =>
        p.num ? (
          <bdi key={i} dir="ltr" className="whitespace-nowrap">
            {p.text}
          </bdi>
        ) : (
          <Fragment key={i}>{p.text}</Fragment>
        ),
      )}
    </>
  )
}
