/**
 * Weight — canonical kg rendered in the user's units with the localised unit label.
 * All stored weights are kg (core/types). Never format weights by hand.
 *
 *   <Weight kg={set.weightKg} />                          // "82.5 ק״ג" (or "181.9 lb")
 *   <Weight kg={best} size="num-lg" condensed />
 *   <Weight kg={delta} sign />                            // "+2.5 ק״ג"
 *   <Weight kg={w} showUnit={false} />                    // value only (unit shown in a column header)
 */
import { formatWeight } from '@/core/units'
import { Num, type NumProps } from './Num'
import { useUnitLabel, useUnits } from './units'

export interface WeightProps extends Omit<NumProps, 'value' | 'unit' | 'maxDecimals'> {
  kg: number | null | undefined
  showUnit?: boolean
}

export function Weight({ kg, showUnit = true, sign, ...rest }: WeightProps) {
  const units = useUnits()
  const label = useUnitLabel()
  let value: string | null = null
  if (kg != null && Number.isFinite(kg)) {
    const s = formatWeight(Math.abs(kg), units)
    value = kg < 0 && s !== '0' ? `−${s}` : sign && kg > 0 ? `+${s}` : s
  }
  return <Num value={value} unit={showUnit && value != null ? label : undefined} {...rest} />
}
