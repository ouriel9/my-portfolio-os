/**
 * Exercises the user has trained, most recent first: a sparkline of the metric the
 * exercise's chart opens on (lib/metrics.defaultMetricFor: e1RM for low-rep work, weight or
 * reps for high-rep work, reps for bodyweight, seconds for timed) and the latest best set
 * (core/stats.bestSetKey, the rule the workout summary and the library use).
 * Search (he/en/aliases) + muscle-group filter (Sheet). Tap → the exercise's Progress tab.
 * At large text sizes the sparkline steps aside so the name keeps the row.
 */
import { useMemo, useState } from 'react'
import { Link } from 'wouter'
import { routes } from '@/app/routes'
import { exerciseSeries } from '@/core/stats'
import type { MuscleGroup } from '@/core/types'
import { searchExercises, useExerciseLookup } from '@/data/library'
import { GROUP_ORDER } from '@/data/muscles'
import { fmtDate, fmtRelativeDays, useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { Sparkline } from '@/ui/chart'
import { cn } from '@/ui/cn'
import { CaretDownIcon, ForwardIcon, MagnifyingGlassIcon, XIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Section } from '@/ui/Section'
import { Sheet } from '@/ui/Sheet'
import type { TrainingIndex } from '../data'
import { defaultMetricFor, metricSeries, withDurations } from '../lib/metrics'
import { progressStrings } from '../strings'
import { MetaLine } from './MetaLine'
import { SetValue } from './SetValue'

export function TrainedExercises({ index }: { index: TrainingIndex }) {
  const s = useStrings(progressStrings)
  const c = useStrings(common)
  const { locale, text } = useL()
  const lookup = useExerciseLookup()
  const [query, setQuery] = useState('')
  const [group, setGroup] = useState<MuscleGroup | 'all'>('all')
  const [sheet, setSheet] = useState(false)

  const items = useMemo(() => {
    const out = []
    for (const [id, sets] of index.setsByExercise) {
      const ex = lookup(id)
      const traits = index.traitsFor(id)
      const timed = ex.logType === 'duration'
      const series = withDurations(exerciseSeries(sets, traits, index.bwAt), sets)
      if (!series.length) continue
      const pts = metricSeries(series, defaultMetricFor(series, sets, traits, timed))
      const last = series[series.length - 1]
      out.push({ id, ex, traits, timed, last, sessions: series.length, spark: pts.map((p) => ({ x: p.at, y: p.value })), lastPR: !!pts[pts.length - 1]?.pr })
    }
    return out.sort((a, b) => b.last.at - a.last.at)
  }, [index, lookup])

  const groups = GROUP_ORDER.filter((g) => items.some((i) => i.ex.group === g))
  const filtered = useMemo(() => {
    const byGroup = group === 'all' ? items : items.filter((i) => i.ex.group === group)
    if (!query.trim()) return byGroup
    const hits = searchExercises(
      byGroup.map((i) => i.ex),
      query,
      locale,
    )
    const rank = new Map(hits.map((e, i) => [e.id, i]))
    return byGroup.filter((i) => rank.has(i.id)).sort((a, b) => rank.get(a.id)! - rank.get(b.id)!)
  }, [items, group, query, locale])

  const when = (t: number) => {
    const days = Math.round((Date.now() - t) / 864e5)
    return days <= 6 ? fmtRelativeDays(t, locale) : fmtDate(t, locale, { day: 'numeric', month: 'short' })
  }

  return (
    <Section title={s.exercisesTitle} gutter={false}>
      {/* Search and filter share a line; at large text sizes the filter wraps below. */}
      <div className="flex flex-wrap gap-2 px-4">
        <label className="relative min-w-0 flex-[1_1_10rem]">
          <span className="sr-only">{s.searchLabel}</span>
          <MagnifyingGlassIcon aria-hidden size={20} className="pointer-events-none absolute start-3 top-1/2 -translate-y-1/2 text-ink-3" />
          <input
            type="search"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={s.searchPlaceholder}
            enterKeyHint="search"
            className="h-11 w-full rounded-md border border-transparent bg-surface ps-10 pe-10 text-body text-ink outline-none focus-visible:border-focus [&::-webkit-search-cancel-button]:hidden"
          />
          {query && (
            <button
              type="button"
              aria-label={s.clearSearch}
              onClick={() => setQuery('')}
              className="press absolute end-0 top-0 grid size-11 place-items-center text-ink-3"
            >
              <XIcon size={18} />
            </button>
          )}
        </label>
        <Button
          variant="secondary"
          className={cn('max-w-full px-3', group !== 'all' && 'text-ink')}
          iconEnd={<CaretDownIcon size={16} weight="bold" />}
          onClick={() => setSheet(true)}
          aria-label={`${s.groupFilter}: ${group === 'all' ? s.allGroups : c.groups[group]}`}
        >
          {group === 'all' ? s.allGroups : c.groups[group]}
        </Button>
      </div>

      {filtered.length === 0 ? (
        <p className="px-4 py-6 text-body text-ink-2">{s.noMatches}</p>
      ) : (
        <ul role="list" className="@container mt-3 border-y border-line">
          {filtered.map((i) => (
            <li key={i.id} className="relative not-last:border-b not-last:border-line">
              <Link
                href={routes.exercise(i.id, 'progress')}
                className="flex min-h-16 items-center gap-3 px-4 py-2 outline-offset-[-2px] transition-colors duration-fast active:bg-press"
              >
                <span className="flex min-w-0 flex-1 flex-col">
                  <span className="break-words text-body text-ink [text-align:match-parent]" dir="auto">
                    {text(i.ex.name)}
                  </span>
                  <MetaLine className="text-caption text-ink-2">
                    {(i.timed || i.last.best) && (
                      <span className="inline-flex flex-wrap items-baseline gap-x-1.5">
                        {i.timed ? (
                          <SetValue kg={null} reps={null} timed durationSec={i.last.maxSec} className="text-ink" />
                        ) : (
                          i.last.best && <SetValue kg={i.last.best.weightKg} reps={i.last.best.reps} bodyweight={i.traits.bodyweight} className="text-ink" />
                        )}
                        {i.traits.perHand && <span>{c.perHand}</span>}
                      </span>
                    )}
                    <span>{when(i.last.at)}</span>
                  </MetaLine>
                </span>
                <span className="hidden shrink-0 @min-[20rem]:block">
                  <Sparkline values={i.spark} lastIsPR={i.lastPR} className="text-ink-3" />
                </span>
                <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
              </Link>
            </li>
          ))}
        </ul>
      )}

      <Sheet open={sheet} onOpenChange={setSheet} title={s.groupFilter}>
        <ListGroup insetDividers={false}>
          <ListRow
            label={s.allGroups}
            selected={group === 'all'}
            onClick={() => {
              setGroup('all')
              setSheet(false)
            }}
          />
          {groups.map((g) => (
            <ListRow
              key={g}
              label={c.groups[g]}
              detail={<Num value={items.filter((i) => i.ex.group === g).length} />}
              selected={group === g}
              onClick={() => {
                setGroup(g)
                setSheet(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>
    </Section>
  )
}
