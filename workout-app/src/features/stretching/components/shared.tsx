/** Small pieces shared by the Stretching screens: the dose sentence, the thumbnail, weekday names. */
import { useMemo } from 'react'
import { useLocale, useStrings } from '@/i18n'
import { StretchStill } from '@/demo3d/still/StretchStill'
import { Interp } from '@/features/programs/components/Interp'
import { Num } from '@/ui'
import type { WeekdayIndex } from '@/features/schedule/schedule'
import type { Dose } from '../lib/model'
import { stretchStrings } from '../strings'

/** "30 s per side", "2 × 20 s per side", "PNF, 2 cycles per side, 30 s each": numbers stay tabular LTR runs. */
export function DoseText({ dose }: { dose: Dose }) {
  const t = useStrings(stretchStrings)
  const n = <Num value={dose.n} />
  switch (dose.kind) {
    case 'plain':
      return <Interp text={t.dosePlain} values={{ n }} />
    case 'plainRounds':
      return <Interp text={t.dosePlainRounds} values={{ n, r: <Num value={dose.r} /> }} />
    case 'perSide':
      return <Interp text={t.dosePerSide} values={{ n }} />
    case 'rounds':
      return <Interp text={t.doseRounds} values={{ n, r: <Num value={dose.r} /> }} />
    case 'extra':
      return <Interp text={t.doseExtra} values={{ n, r: <Num value={dose.r} /> }} />
    case 'only':
      return <Interp text={t.doseOnly} values={{ n, side: t.side.dominant.toLowerCase() }} />
    case 'pnf':
      return <Interp text={t.dosePnf} values={{ n, c: <Num value={dose.c} /> }} />
    case 'pnfOnly':
      return <Interp text={t.dosePnfOnly} values={{ c: <Num value={dose.c} />, side: t.side.dominant.toLowerCase() }} />
  }
}

/** A list thumbnail of an item (nothing for a text-only item). */
export function Thumb({ item, label, size = 44 }: { item: string; label: string; size?: number }) {
  return (
    <span className="shrink-0 empty:hidden">
      <StretchStill item={item} thumb size={size} label={label} />
    </span>
  )
}

/** Short weekday names in the language, indexed Sunday = 0. */
export function useWeekdayNames(style: 'short' | 'long' = 'short'): Record<WeekdayIndex, string> {
  const locale = useLocale()
  return useMemo(() => {
    const f = new Intl.DateTimeFormat(locale === 'he' ? 'he-IL' : 'en-US', {
      weekday: style,
    })
    // 2024-01-07 is a Sunday.
    return Object.fromEntries([0, 1, 2, 3, 4, 5, 6].map((i) => [i, f.format(new Date(2024, 0, 7 + i))])) as Record<WeekdayIndex, string>
  }, [locale, style])
}
