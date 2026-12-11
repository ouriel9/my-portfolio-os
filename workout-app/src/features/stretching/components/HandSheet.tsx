/**
 * The first-start question (V3-SPEC §10.4 row 34): dominant hand and backhand, asked once before the
 * first stretch session. The dominant side goes first and gets the extra shoulder sets. Both can be
 * changed in Settings. Saving continues into the start the lifter asked for.
 */
import { useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import { useStrings } from '@/i18n'
import { Button, SegmentedControl, Sheet } from '@/ui'
import { stretchStrings } from '../strings'

export function HandSheet({ open, onOpenChange, onDone }: { open: boolean; onOpenChange: (o: boolean) => void; onDone: () => void }) {
  const t = useStrings(stretchStrings)
  const s = useSettings()
  const [hand, setHand] = useState<'left' | 'right'>(s.dominantHand ?? 'right')
  const [back, setBack] = useState<'one' | 'two'>(s.backhand ?? 'two')
  const save = async () => {
    await setSettings({ dominantHand: hand, backhand: back })
    onOpenChange(false)
    onDone()
  }
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.handTitle}
      description={t.handBody}
      footer={
        <Button size="lg" block onClick={() => void save()}>
          {t.handSave}
        </Button>
      }
    >
      <div className="flex flex-col gap-4 pb-2" data-testid="stretch-hand-sheet">
        <div className="flex flex-col gap-2">
          <h3 className="text-label text-ink-2">{t.hand}</h3>
          <SegmentedControl
            label={t.hand}
            value={hand}
            onValueChange={setHand}
            options={[
              { value: 'right', label: t.right },
              { value: 'left', label: t.left },
            ]}
          />
        </div>
        <div className="flex flex-col gap-2">
          <h3 className="text-label text-ink-2">{t.backhand}</h3>
          <SegmentedControl
            label={t.backhand}
            value={back}
            onValueChange={setBack}
            options={[
              { value: 'two', label: t.two },
              { value: 'one', label: t.one },
            ]}
          />
        </div>
      </div>
    </Sheet>
  )
}
