/**
 * /exercises/stretch/:id — a stretch, mobility or drill item's page (V3-SPEC §10.4 row 45): the
 * still, the default hold, the sides, how to do it, "When to stop" and the no-equipment version.
 * Opened from the library's Stretching chip. It starts nothing: a stretch session always comes from a
 * routine (the app has no single-item flow), so the routines that hold the item are listed instead.
 */
import { useState } from 'react'
import { useParams } from 'wouter'
import { routes } from '@/app/routes'
import { getStretchItem, stretchMeta } from '@/data/stretches'
import { StretchStill } from '@/demo3d/still/StretchStill'
import { useRoutines } from '@/features/stretching/hooks'
import { routineName } from '@/features/stretching/lib/seed'
import { newSlot, slotDose } from '@/features/stretching/lib/model'
import { DoseText } from '@/features/stretching/components/shared'
import { stretchStrings } from '@/features/stretching/strings'
import { useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { EmptyState } from '@/ui/EmptyState'
import { WarningCircleIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { BidiText } from './components/BidiText'
import { routinesWithItem, sideRefText } from './StretchModel'
import { exStrings } from './strings'

export default function StretchItemPage() {
  const params = useParams<{ id: string }>()
  const id = safeDecode(params.id ?? '')
  const item = getStretchItem(id)
  const t = useStrings(exStrings)
  if (!item) {
    return (
      <>
        <PageHeader title={t.stretchItemNotFound} back={routes.stretchCatalog} compact />
        <EmptyState fill title={t.stretchItemNotFound} description={t.notFoundBody} />
      </>
    )
  }
  return <StretchItemView id={id} />
}

function StretchItemView({ id }: { id: string }) {
  const t = useStrings(exStrings)
  const s = useStrings(stretchStrings)
  const c = useStrings(common)
  const { text, list } = useL()
  const locale = useLocale()
  const item = getStretchItem(id)!
  const meta = stretchMeta(id)
  const [side, setSide] = useState<'right' | 'left'>('right')
  // Seeds the bundled routines when missing, so the links below always resolve.
  const routines = useRoutines()

  const slot = newSlot(id)
  const setup = list(item.content?.setup)
  const steps = list(item.content?.execution)
  const why = new Map((item.content?.richCues ?? []).map((r) => [r.id, r.detail]))
  const pnf = item.hold?.pnf
  const muscles = (item.stretched ?? []).map((m) => c.muscles[m] ?? m)
  const inRoutines = routinesWithItem(routines ?? [], id)
  const name = text(item.name)

  return (
    <>
      <PageHeader title={name} compactTitle={name} back={routes.stretchCatalog} subtitle={t.stretchKinds[item.kind === 'mobility' || item.kind === 'drill' ? item.kind : 'stretch']} />

      <div className="flex flex-col gap-6 pb-8" data-testid="stretch-item-page">
        <div className="flex flex-col items-center gap-3 px-4">
          <StretchStill item={id} side={item.perSide ? side : undefined} size={360} label={name} className="mx-auto" />
          {item.perSide && (
            <div className="w-full max-w-[360px]">
              <SegmentedControl
                label={s.sides}
                value={side}
                onValueChange={setSide}
                options={[
                  { value: 'right', label: s.side.right },
                  { value: 'left', label: s.side.left },
                ]}
              />
            </div>
          )}
        </div>

        <ListGroup title={t.stretchHoldTitle} footer={meta?.optIn ? t.stretchOptIn : undefined}>
          <ListRow
            label={s.hold}
            detail={slot ? <DoseText dose={slotDose(slot, item)} /> : undefined}
          />
          <ListRow
            label={s.sides}
            detail={item.perSide ? t.stretchBothSides : t.stretchOneSide}
            description={
              item.perSide && item.sideRef ? <BidiText text={s.sidesRight.replace('{ref}', sideRefText(text(item.sideRef), locale))} /> : undefined
            }
          />
          {muscles.length > 0 && <ListRow label={s.stretches} detail={muscles.join(' · ')} />}
        </ListGroup>

        {(setup.length > 0 || steps.length > 0) && (
          <section className="flex flex-col gap-2 px-4" aria-labelledby="stretch-how">
            <h2 id="stretch-how" className="flex min-h-11 items-end pb-1 text-label text-ink-2">
              {s.howTo}
            </h2>
            {setup.length > 0 && <p className="text-body text-ink-2">{setup[0]}</p>}
            {steps.length > 0 && (
              <ol className="flex list-decimal flex-col gap-3 ps-5 text-body text-ink marker:text-ink-3">
                {steps.map((step, i) => (
                  <li key={i}>
                    <BidiText text={step} />
                    {why.get(`step-${i + 1}`) && (
                      <span className="mt-1 block text-caption text-ink-2">
                        <BidiText text={text(why.get(`step-${i + 1}`))} />
                      </span>
                    )}
                  </li>
                ))}
              </ol>
            )}
          </section>
        )}

        {pnf && (
          <section className="flex flex-col gap-1 px-4">
            <h2 className="flex min-h-11 items-end pb-1 text-label text-ink-2">{s.pnfTitle}</h2>
            <p className="text-body text-ink">
              <BidiText text={text(pnf.cue)} />
            </p>
          </section>
        )}

        {meta && meta.stop.length > 0 && (
          <ListGroup title={s.stop}>
            {meta.stop.map((x, i) => (
              <ListRow key={i} icon={<WarningCircleIcon />} label={<BidiText text={x[locale] || x.en} />} />
            ))}
          </ListGroup>
        )}

        {meta?.substitution && (
          <section className="flex flex-col gap-1 px-4">
            <h2 className="flex min-h-11 items-end pb-1 text-label text-ink-2">{s.substitution}</h2>
            <p className="text-body text-ink">
              <BidiText text={meta.substitution[locale] || meta.substitution.en} />
            </p>
          </section>
        )}

        {inRoutines.length > 0 && (
          <ListGroup title={t.stretchInRoutines} footer={t.stretchInRoutinesFooter}>
            {inRoutines.map((r) => (
              <ListRow key={r.id} label={routineName(r, locale)} href={routes.stretchRoutine(r.id)} />
            ))}
          </ListGroup>
        )}
      </div>
    </>
  )
}

function safeDecode(v: string): string {
  try {
    return decodeURIComponent(v)
  } catch {
    return v
  }
}
