/**
 * v3 (b, phase 2a): what Spotter reads from Health Connect and why, shown before Health Connect's own
 * permission screen (V3-SPEC §10.2 row 23; the native rationale activity says the same inside Health
 * Connect). "Continue to permissions" opens the system screen.
 */
import { useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { Sheet } from '@/ui/Sheet'
import { importStrings } from '../strings'

export function PermissionSheet({
  open,
  onOpenChange,
  historyAvailable,
  onContinue,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  historyAvailable: boolean
  onContinue: () => void
}) {
  const t = useStrings(importStrings)
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.permTitle}
      footer={
        <div className="flex flex-col gap-2">
          <Button
            size="lg"
            block
            onClick={() => {
              onOpenChange(false)
              onContinue()
            }}
          >
            {t.permContinue}
          </Button>
          <Button variant="ghost" block onClick={() => onOpenChange(false)}>
            {t.permNotNow}
          </Button>
        </div>
      }
    >
      <div className="flex flex-col gap-3 pb-2">
        <p className="text-body text-ink">{t.permRead}</p>
        <p className="text-body text-ink-2">{t.permUse}</p>
        {historyAvailable && <p className="text-body text-ink-2">{t.permHistory}</p>}
        <p className="text-body text-ink-2">{t.permRevoke}</p>
      </div>
    </Sheet>
  )
}
