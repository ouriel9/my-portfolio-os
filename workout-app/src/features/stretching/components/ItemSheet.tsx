/**
 * An item's page as a sheet (V3-SPEC §9.3, §10.4 row 33): the still, the dose, how to do it, what
 * the right side means, the PNF cue, when to stop and the no-equipment set-up. Opened from the
 * routine preview and the editor's picker; it never starts anything.
 */
import { useL, useLocale, useStrings } from '@/i18n'
import { getStretchItem, stretchMeta } from '@/data/stretches'
import { StretchStill } from '@/demo3d/still/StretchStill'
import { BidiText } from '@/features/exercises/components/BidiText'
import { Button, Sheet, SheetClose } from '@/ui'
import { newSlot } from '../lib/model'
import { slotDose } from '../lib/model'
import { stretchStrings } from '../strings'
import { DoseText } from './shared'

export function ItemSheet({ itemId, onClose }: { itemId: string | null; onClose: () => void }) {
  const t = useStrings(stretchStrings)
  const { text, list } = useL()
  const locale = useLocale()
  const item = itemId ? getStretchItem(itemId) : undefined
  const meta = itemId ? stretchMeta(itemId) : undefined
  const slot = itemId ? newSlot(itemId) : null
  const steps = item?.content ? list(item.content.execution) : []
  const setup = item?.content ? list(item.content.setup) : []
  const pnf = item?.hold?.pnf
  return (
    <Sheet
      open={!!item}
      onOpenChange={(o) => !o && onClose()}
      title={item ? text(item.name) : ''}
      footer={
        <SheetClose
          render={
            <Button variant="secondary" size="lg" block>
              {t.close}
            </Button>
          }
        />
      }
    >
      {item && (
        <div className="flex flex-col gap-4 pb-2" data-testid="stretch-item-sheet">
          <div className="flex justify-center">
            <StretchStill item={item.id} size={280} label={text(item.name)} />
          </div>
          {slot && (
            <p className="text-body text-ink">
              <DoseText dose={slotDose(slot, item)} />
            </p>
          )}
          {meta?.optIn && <p className="text-caption text-ink-2">{t.optIn}</p>}
          {item.perSide && item.sideRef && (
            <p className="text-caption text-ink-2">
              <BidiText text={text(item.sideRef)} />
            </p>
          )}
          {setup.length > 0 && <p className="text-body text-ink-2">{setup[0]}</p>}
          {steps.length > 0 && (
            <section className="flex flex-col gap-2">
              <h3 className="text-label text-ink-2">{t.howTo}</h3>
              <ol className="flex list-decimal flex-col gap-2 ps-5 text-body text-ink marker:text-ink-3">
                {steps.map((s, i) => (
                  <li key={i}>
                    <BidiText text={s} />
                  </li>
                ))}
              </ol>
            </section>
          )}
          {pnf && (
            <section className="flex flex-col gap-1">
              <h3 className="text-label text-ink-2">{t.pnfTitle}</h3>
              <p className="text-body text-ink">
                <BidiText text={text(pnf.cue)} />
              </p>
            </section>
          )}
          {meta && meta.stop.length > 0 && (
            <section className="flex flex-col gap-1">
              <h3 className="text-label text-ink-2">{t.stop}</h3>
              <ul className="flex list-disc flex-col gap-1 ps-5 text-body text-ink marker:text-ink-3">
                {meta.stop.map((s, i) => (
                  <li key={i}>
                    <BidiText text={s[locale] || s.en} />
                  </li>
                ))}
              </ul>
            </section>
          )}
          {meta?.substitution && (
            <section className="flex flex-col gap-1">
              <h3 className="text-label text-ink-2">{t.substitution}</h3>
              <p className="text-body text-ink">
                <BidiText text={meta.substitution[locale] || meta.substitution.en} />
              </p>
            </section>
          )}
        </div>
      )}
    </Sheet>
  )
}
