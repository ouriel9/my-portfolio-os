/**
 * "est. finish 19:52" (3.2, requests §17): the live workout's estimated end, quiet (small, the
 * third ink, no colour that warns). `short` drops "estimated" where the line is tight.
 */
import { fmtDate, useL, useStrings } from '@/i18n'
import { Num } from '@/ui'
import { cn } from '@/ui/cn'
import { Interp } from '@/features/programs/components/Interp'
import { planStrings } from '@/features/schedule/planStrings'

export function EndEstimate({ at, short = false, className }: { at: number; short?: boolean; className?: string }) {
  const t = useStrings(planStrings)
  const { locale } = useL()
  const time = fmtDate(at, locale, { hour: '2-digit', minute: '2-digit' })
  return (
    <span className={cn('whitespace-nowrap', className)} data-testid="ends-estimate" aria-label={t.endsEstimateLabel(time)}>
      <span aria-hidden>
        <Interp text={short ? t.endsShort : t.endsEstimate} values={{ time: <Num value={time} /> }} />
      </span>
    </span>
  )
}
