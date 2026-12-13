/**
 * Plain-string counterpart of <BidiText> (exercises module): wraps number runs
 * such as "45°" or "60%" in Unicode isolates (LRI … PDI) so they keep their
 * order inside Hebrew text. For strings that cannot carry markup: toasts,
 * interpolated descriptions. In JSX, render <BidiText text={…} /> instead.
 */
import { splitNumberRuns } from '@/features/exercises/text'

const LRI = '⁦'
const PDI = '⁩'

export function isolateNumberRuns(text: string): string {
  const parts = splitNumberRuns(text)
  if (parts.length === 1 && !parts[0].num) return text
  return parts.map((p) => (p.num ? `${LRI}${p.text}${PDI}` : p.text)).join('')
}
