/**
 * The DOM side of the anatomy views (V3-SPEC §10.3 rows 28–30): the work-map legend, the "Muscles in
 * this exercise" list (the same data as text, for screen readers and colour-blind use) and the region
 * sheet a tap on the figure or a list row opens. Colour is never the only cue: every level is also a
 * word, the stabiliser is an outline and limited evidence a hatch, in the legend as on the figure.
 */
import type { CSSProperties } from 'react'
import { useL, useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { ListGroup, ListRow } from '@/ui/List'
import { Sheet } from '@/ui/Sheet'
import { ArrowSquareOutIcon } from '@/ui/icons'
import { sourceOf } from '@/data/anatomy'
import { workRamp, type WorkRamp } from '@/demo3d/anatomy/palette'
import { anatomyStrings } from '../anatomyStrings'
import { type MuscleRow, type RegionTarget, evidenceStrength, sourceUrl } from '../anatomyModel'

export const rampFor = (accent: string | undefined): WorkRamp => workRamp(accent)

const levelColor = (ramp: WorkRamp, level: 1 | 2 | 3) => (level === 3 ? ramp.high : level === 2 ? ramp.moderate : ramp.low)

/** The hatch as the figure draws it: lighter diagonal stripes over the level colour. */
const hatchStyle = (ramp: WorkRamp, under: string): CSSProperties => ({
  backgroundImage: `repeating-linear-gradient(135deg, ${under} 0 3px, ${ramp.base} 3px 5px)`,
})

/** A level swatch: filled, an outline for a stabiliser, hatched for limited evidence. */
export function LevelSwatch({ ramp, level, stabiliser, hatched, className }: {
  ramp: WorkRamp
  level: 1 | 2 | 3
  stabiliser?: boolean
  hatched?: boolean
  className?: string
}) {
  const fill = levelColor(ramp, level)
  const style: CSSProperties = stabiliser
    ? { background: ramp.base, boxShadow: `inset 0 0 0 2px ${ramp.low}` }
    : hatched
      ? hatchStyle(ramp, fill)
      : { background: fill }
  return <span aria-hidden className={cn('inline-block size-4 shrink-0 rounded-sm ring-1 ring-line', className)} style={style} />
}

/* ───────────────────────── legend ───────────────────────── */

export function WorkMapLegend({ ramp }: { ramp: WorkRamp }) {
  const t = useStrings(anatomyStrings)
  const item = (swatch: React.ReactNode, label: string) => (
    <li className="flex items-center gap-1.5">
      {swatch}
      <span>{label}</span>
    </li>
  )
  return (
    <section aria-label={t.legendLabel} data-anatomy-legend className="flex flex-col gap-2 text-caption text-ink-2">
      <ul role="list" className="flex flex-wrap items-center gap-x-4 gap-y-2">
        {item(<LevelSwatch ramp={ramp} level={3} />, t.levels[3])}
        {item(<LevelSwatch ramp={ramp} level={2} />, t.levels[2])}
        {item(<LevelSwatch ramp={ramp} level={1} />, t.levels[1])}
        {item(<LevelSwatch ramp={ramp} level={1} stabiliser />, t.stabiliser)}
        {item(<LevelSwatch ramp={ramp} level={3} hatched />, t.hatchKey)}
      </ul>
      <p className="text-ink-3">{t.notEmg}</p>
    </section>
  )
}

/* ───────────────────────── list ───────────────────────── */

export function ExerciseMuscleList({
  rows,
  cited,
  ramp,
  onOpen,
  embedded,
}: {
  rows: readonly MuscleRow[]
  cited: boolean
  ramp: WorkRamp
  onOpen: (row: MuscleRow) => void
  /** Inside a section titled by the caller (a Collapsible): no title, no outer hairlines, no bleed. */
  embedded?: boolean
}) {
  const t = useStrings(anatomyStrings)
  const L = useL()
  if (!rows.length) return null
  return (
    <div data-anatomy-list className={cn('flex flex-col gap-1', !embedded && '-mx-4')}>
      <ListGroup title={embedded ? undefined : t.listTitle} bare={embedded} footer={cited ? undefined : t.noMap}>
        {rows.map((r) => {
          const level = r.stabiliser ? t.stabiliser : t.levels[r.level]
          const bits = [
            r.evidence ? t.evidence[evidenceStrength(r.evidence)] : null,
            r.contested ? t.contested : null,
            r.side !== 'both' ? t.side[r.side] : null,
          ].filter(Boolean)
          return (
            <ListRow
              key={r.key}
              icon={<LevelSwatch ramp={ramp} level={r.level} stabiliser={r.stabiliser} hatched={r.hatched} className="size-5" />}
              label={L.text(r.name)}
              description={bits.length ? bits.join(' · ') : undefined}
              detail={level}
              onClick={() => onOpen(r)}
              chevron
            />
          )
        })}
      </ListGroup>
    </div>
  )
}

/* ───────────────────────── region sheet ───────────────────────── */

export function RegionSheet({
  target,
  ramp,
  onClose,
}: {
  target: RegionTarget | null
  ramp: WorkRamp
  onClose: () => void
}) {
  const t = useStrings(anatomyStrings)
  const L = useL()
  const row = target?.kind === 'row' ? target.row : null
  const name = target ? L.text(target.kind === 'row' ? target.row.name : target.name) : ''
  const deep = target ? (target.kind === 'row' ? target.row.deep : target.deep) : false
  return (
    <Sheet open={!!target} onOpenChange={(o) => !o && onClose()} title={name || t.listTitle}>
      {target && (
        <div data-region-sheet={target.kind === 'row' ? target.row.region : target.region} className="flex flex-col gap-4 pb-4">
          {deep && <p className="text-caption text-ink-2">{t.deep}</p>}
          {row ? (
            <>
              <dl className="flex flex-wrap items-center gap-x-3 gap-y-2">
                <dt className="text-caption text-ink-3">{t.effort}</dt>
                <dd className="flex items-center gap-2 text-label text-ink">
                  <LevelSwatch ramp={ramp} level={row.level} stabiliser={row.stabiliser} hatched={row.hatched} />
                  {row.stabiliser ? t.stabiliser : t.levels[row.level]}
                </dd>
                {row.side !== 'both' && <dd className="text-caption text-ink-2">{t.side[row.side]}</dd>}
              </dl>
              {(row.evidence || row.contested) && (
                <div className="flex flex-wrap gap-2">
                  {row.evidence && <Badge>{t.evidence[evidenceStrength(row.evidence)]}</Badge>}
                  {row.contested && <Badge>{t.contested}</Badge>}
                </div>
              )}
              {row.note && <p className="text-body text-ink">{L.text(row.note)}</p>}
              <p className="text-caption text-ink-3">{t.notEmg}</p>
              {row.sources.length > 0 && (
                <section className="flex flex-col gap-1">
                  <h3 className="text-label text-ink-2">{t.sources}</h3>
                  <ul role="list" className="flex flex-col">
                    {row.sources.map((k) => {
                      const s = sourceOf(k)
                      const url = sourceUrl(s)
                      // a source with no named authors (a registry, an unsigned review) leads with its title
                      const text = s.authors ? `${s.authors} ${s.year}. ${s.title}` : `${s.title} (${s.year})`
                      return (
                        <li key={k}>
                          {url ? (
                            <a
                              href={url}
                              target="_blank"
                              rel="noopener noreferrer"
                              className="flex min-h-11 items-start gap-2 py-2 text-caption text-ink-2 underline decoration-line underline-offset-4 active:text-ink"
                            >
                              <bdi dir="ltr" className="min-w-0 break-words">
                                {text}
                              </bdi>
                              <ArrowSquareOutIcon aria-hidden className="mt-0.5 size-4 shrink-0" />
                              <span className="sr-only">{t.opensExternally}</span>
                            </a>
                          ) : (
                            <p className="py-2 text-caption text-ink-2">
                              <bdi dir="ltr">{text}</bdi>
                            </p>
                          )}
                        </li>
                      )
                    })}
                  </ul>
                </section>
              )}
            </>
          ) : (
            <p className="text-body text-ink-2">{t.notWorked}</p>
          )}
        </div>
      )}
    </Sheet>
  )
}

function Badge({ children }: { children: React.ReactNode }) {
  return <span className="inline-flex h-7 items-center rounded-full bg-tonal px-2.5 text-caption text-ink">{children}</span>
}
