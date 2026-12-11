/**
 * Tennis on the watch on the activity detail (design §5.7): one row per set (only while the score
 * is the watch's own, not retyped), the points won, the format, and the hint for an imported match
 * whose score is still on the watch.
 */
import { useState, type ReactNode } from 'react'
import { useSettings } from '@/app/settings'
import { formatScore, formatScoreDisplay, pointsShare } from '@/core/tennisScore'
import type { Activity, TennisFormat } from '@/core/types'
import { useStrings } from '@/i18n'
import { Interp } from '@/features/programs/components/Interp'
import { focusStrings } from '@/features/focus/strings'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { getWatchMetrics, type OpenWatchStatus } from '@/native/watchMetrics'
import { tap } from '@/native/haptics'
import { WatchIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { activityStrings } from '../strings'
import { ScoreText, setText } from './ScoreText'

type Strings = (typeof activityStrings)['en']

/** The watch's answer as a sentence of its own (the focus strings continue "Last request …: "). */
export const askSentence = (text: string) => text.charAt(0).toUpperCase() + text.slice(1)

export interface DetailRow {
  label: string
  detail?: ReactNode
  description?: ReactNode
}

/** The format as short facts: "Best of 3 · Ad · Tiebreak at 6–6 · Match tiebreak to 10". */
export function formatFacts(f: TennisFormat, t: Strings): string[] {
  const p = t.formatParts
  return [
    f.sets === 3 ? p.bestOf3 : p.oneSet,
    f.ad ? p.ad : p.noAd,
    f.tb ? p.tiebreak : p.noTiebreak,
    ...(f.sets === 3 ? [f.mtb ? p.matchTiebreak : p.fullSet] : []),
  ]
}

/** The rows after the score row: sets, points won, format. */
export function tennisRows(a: Pick<Activity, 'tennis'>, t: Strings): DetailRow[] {
  const tn = a.tennis
  if (!tn) return []
  const rows: DetailRow[] = []
  // The per-set rows tell the watch's score set by set; a retyped score no longer matches them.
  const own = tn.sets?.length && tn.score && formatScoreDisplay(formatScore(tn.sets)) === formatScoreDisplay(tn.score)
  if (own) {
    let n = 0
    for (const row of tn.sets!) {
      const label = row[4] === 2 ? t.matchTiebreak : t.setN(++n)
      rows.push({ label, detail: <ScoreText score={setText(row)} /> })
    }
  }
  const pct = pointsShare(tn.points)
  if (tn.points && pct != null) {
    const [won, lost] = tn.points
    rows.push({
      label: t.pointsWon,
      detail: <Interp text={t.pointsOf} values={{ won: <Num value={won} />, total: <Num value={won + lost} />, pct: <Num value={`${pct}%`} /> }} />,
    })
  }
  if (tn.format) {
    rows.push({
      label: t.format,
      description: (
        <MetaLine>
          {formatFacts(tn.format, t).map((x) => (
            <span key={x}>{x}</span>
          ))}
        </MetaLine>
      ),
    })
  }
  return rows
}

/**
 * An imported "Spotter Tennis" match whose summary has not arrived: the score leaves the watch only
 * while Spotter is open there, so the row asks the watch to open it (`openWatchApp`).
 */
export function ScorePending({ activity: a, className }: { activity: Pick<Activity, 'tennis'>; className?: string }) {
  const t = useStrings(activityStrings)
  const fs = useStrings(focusStrings)
  const { garminEnabled } = useSettings()
  const [asking, setAsking] = useState(false)
  const [status, setStatus] = useState<OpenWatchStatus | null>(null)
  if (!a.tennis?.watchPending || a.tennis.watch) return null
  const bridge = getWatchMetrics()
  const canAsk = bridge.available && garminEnabled
  const ask = () => {
    if (asking) return
    tap()
    setAsking(true)
    void bridge
      .openWatchApp()
      .then(setStatus)
      .finally(() => setAsking(false))
  }
  return (
    <ListGroup className={className} footer={status ? <span role="status">{askSentence(fs.watchAskStatus[status])}</span> : undefined}>
      {canAsk ? (
        <ListRow icon={<WatchIcon />} label={t.openOnWatch} description={asking ? fs.watchAsking : t.scorePending} onClick={ask} />
      ) : (
        <ListRow icon={<WatchIcon />} label={t.scorePending} />
      )}
    </ListGroup>
  )
}
