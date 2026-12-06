// V2-STUB owner: CUE-UI
/**
 * Bottom sheet for a cue's "?" — the cue as its title, the detail text, the diagram
 * (ui/diagrams/DiagramView). Controlled: open / onOpenChange.
 *
 *   <CueSheet exerciseId={id} cue={cue} open={open} onOpenChange={setOpen} />
 */
import type { RichCue } from '@/core/types'
import { useL } from '@/i18n'
import { Sheet } from '@/ui/Sheet'

export interface CueSheetProps {
  exerciseId: string
  /** The cue to explain (null keeps the sheet's last content while it animates out). */
  cue: RichCue | null
  open: boolean
  onOpenChange: (open: boolean) => void
}

export function CueSheet({ cue, open, onOpenChange }: CueSheetProps) {
  const L = useL()
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={cue ? L.text(cue.text) : ''}>
      <p data-v2-stub="CueSheet" className="px-4 pb-6 text-body text-ink-2">
        {cue ? L.text(cue.detail) : null}
      </p>
    </Sheet>
  )
}

export default CueSheet
