/** "≈ 380 קק״ל" — an estimate: the ≈ leads in reading order, Num sets the unit's side. */
import { useLocale, useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'
import { progressStrings } from '../strings'

export function Kcal({ value, className }: { value: number; className?: string }) {
  const s = useStrings(progressStrings)
  const rtl = useLocale() === 'he'
  return (
    <bdi dir={rtl ? 'rtl' : 'ltr'} className={cn('whitespace-nowrap', className)}>
      ≈ <Num value={value} maxDecimals={0} unit={s.kcal} />
    </bdi>
  )
}
