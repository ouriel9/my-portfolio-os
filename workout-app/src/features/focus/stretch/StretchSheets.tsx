/**
 * The guided session's sheets: the "⋯ עוד" menu (skip this item · finish now · discard, which asks
 * first) and the resume sheet after a pause on hide (V3-SPEC §9.6, §10.4 row 40): "Continue from …"
 * is the default and the big one; "Jump to where the plan would be now" is the other.
 */
import { useState } from 'react'
import { tpl } from '@/features/workout/tpl'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { ConfirmDialog } from '@/ui/ConfirmDialog'
import { formatClock } from '@/ui/Duration'
import { FlagIcon, PlayIcon, SkipForwardIcon, TrashIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import type { Side } from './model'
import { stretchRunStrings } from './strings'

export function StretchMenu({
  open,
  onOpenChange,
  canSkip,
  watchLeads,
  onSkipItem,
  onFinish,
  onDiscard,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  canSkip: boolean
  /** The watch app is open: say that it keeps counting while the phone is away. */
  watchLeads: boolean
  onSkipItem: () => void
  onFinish: () => void
  onDiscard: () => void
}) {
  const t = useStrings(stretchRunStrings)
  const [ask, setAsk] = useState(false)
  const close = (fn: () => void) => () => {
    onOpenChange(false)
    fn()
  }
  return (
    <>
      <Sheet open={open} onOpenChange={onOpenChange} title={t.menuTitle} description={watchLeads ? t.watchLeads : undefined} contentClassName="px-0">
        <div data-stretch-menu="" className="flex flex-col gap-4 pb-2">
          <ListGroup>
            <ListRow icon={<SkipForwardIcon weight="fill" />} label={t.menuSkipItem} description={t.menuSkipItemSub} onClick={close(onSkipItem)} disabled={!canSkip} size="lg" />
            <ListRow icon={<FlagIcon />} label={t.menuFinish} description={t.menuFinishSub} onClick={close(onFinish)} disabled={!canSkip} size="lg" />
          </ListGroup>
          <ListGroup>
            <ListRow icon={<TrashIcon />} label={t.menuDiscard} onClick={close(() => setAsk(true))} destructive size="lg" />
          </ListGroup>
        </div>
      </Sheet>
      <ConfirmDialog open={ask} onOpenChange={setAsk} title={t.discardTitle} description={t.discardBody} confirmLabel={t.discardConfirm} cancelLabel={t.cancel} onConfirm={onDiscard} />
    </>
  )
}

export function ResumeSheet({
  open,
  item,
  side,
  pausedSec,
  onContinue,
  onJump,
  onDismiss,
}: {
  open: boolean
  item: string
  side: Side | null
  /** How long the session has been paused, seconds. */
  pausedSec: number
  onContinue: () => void
  onJump: () => void
  /** Closed without a choice: the session stays paused. */
  onDismiss: () => void
}) {
  const t = useStrings(stretchRunStrings)
  const where = side ? `${item} · ${t.side[side]}` : item
  return (
    <Sheet open={open} onOpenChange={(o) => !o && onDismiss()} title={t.resumeTitle} contentClassName="pb-2">
      <div data-resume-sheet="" className="flex flex-col gap-3">
        <Choice primary onPress={onContinue} testid="continue" icon={<PlayIcon weight="fill" />}>
          <span className="line-clamp-2 text-[20px] leading-tight font-bold">{tpl(t.resumeContinue, { item: <bdi>{where}</bdi> })}</span>
          <span className="text-[16px] leading-tight font-medium opacity-85">
            {tpl(t.resumePausedFor, {
              time: <Num value={formatClock(pausedSec)} />,
            })}
          </span>
        </Choice>
        <Choice onPress={onJump} testid="jump" icon={<SkipForwardIcon weight="bold" />}>
          <span className="text-[18px] leading-tight font-semibold">{t.resumeJump}</span>
          <span className="text-[15px] leading-snug text-ink-2">{t.resumeJumpSub}</span>
        </Choice>
      </div>
    </Sheet>
  )
}

function Choice({ primary, onPress, testid, icon, children }: { primary?: boolean; onPress: () => void; testid: string; icon: React.ReactNode; children: React.ReactNode }) {
  return (
    <button
      type="button"
      onClick={onPress}
      data-resume={testid}
      className={cn(
        'press flex min-h-[88px] w-full items-center gap-4 rounded-xl px-5 py-3 text-start outline-offset-4 active:opacity-90',
        primary ? 'border border-go-edge bg-go text-go-ink' : 'border border-line bg-raised text-ink light:bg-surface',
      )}
    >
      <span aria-hidden className="shrink-0 [&_svg]:size-8">
        {icon}
      </span>
      <span className="flex min-w-0 flex-1 flex-col gap-1">{children}</span>
    </button>
  )
}
