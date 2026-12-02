/**
 * Export hand-off: prepares the file (JSON backup or CSV of sets), shows what is
 * in it, then saves it (Blob + anchor), shares it (Web Share with files, when the
 * platform has it) or copies it as text (the fallback that works everywhere,
 * including WebViews that ignore downloads).
 */
import { useEffect, useState, type ReactNode } from 'react'
import { Capacitor } from '@capacitor/core'
import { exportBackup } from '@/core/repo'
import { useExerciseLookup } from '@/data/library'
import { useL, useStrings } from '@/i18n'
import { success } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { CopyIcon, DownloadSimpleIcon, ShareNetworkIcon } from '@/ui/icons'
import { formatNum, Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { Skeleton } from '@/ui/Skeleton'
import { toast, toastError } from '@/ui/Toaster'
import {
  backupFilename,
  canShareFile,
  copyText,
  csvBlob,
  exportSetsCsv,
  formatBytes,
  saveBlob,
  shareFile,
  summarizeBackup,
} from '../backup'
import { fill } from '../rich'
import { settingsStrings } from '../strings'

export type ExportKind = 'backup' | 'csv'

interface Prepared {
  file: File
  text: string
  sessions: number
  sets: number
}

const native = (() => {
  try {
    return Capacitor.isNativePlatform()
  } catch {
    return false
  }
})()

export function ExportSheet({ kind, onClose }: { kind: ExportKind | null; onClose: () => void }) {
  const t = useStrings(settingsStrings)
  const [shownKind, setShownKind] = useState<ExportKind>('backup')
  if (kind && kind !== shownKind) setShownKind(kind)
  return (
    <Sheet
      open={kind != null}
      onOpenChange={(o) => !o && onClose()}
      title={shownKind === 'backup' ? t.exportTitle : t.exportCsvTitle}
    >
      {kind && <ExportBody key={kind} kind={kind} onDone={onClose} />}
    </Sheet>
  )
}

function ExportBody({ kind, onDone }: { kind: ExportKind; onDone: () => void }) {
  const t = useStrings(settingsStrings)
  const { text: l } = useL()
  const lookup = useExerciseLookup()
  const [prep, setPrep] = useState<Prepared | null>(null)
  const [failed, setFailed] = useState(false)

  useEffect(() => {
    let alive = true
    const run = async () => {
      const now = new Date()
      if (kind === 'backup') {
        const b = await exportBackup()
        const text = JSON.stringify(b)
        const s = summarizeBackup(b)
        const name = backupFilename('backup', now)
        return { file: new File([text], name, { type: 'application/json' }), text, sessions: s.sessions, sets: s.sets }
      }
      const csv = await exportSetsCsv((id) => l(lookup(id).name))
      const name = backupFilename('csv', now)
      const blob = csvBlob(csv)
      return { file: new File([blob], name, { type: blob.type }), text: csv, sessions: 0, sets: Math.max(0, csv.split('\n').length - 1) }
    }
    run()
      .then((p) => alive && setPrep(p))
      .catch(() => alive && setFailed(true))
    return () => {
      alive = false
    }
    // The lookup only adds custom exercises; one snapshot per open is enough.
  }, [kind])

  const name = prep?.file.name ?? backupFilename(kind === 'backup' ? 'backup' : 'csv')
  const size = prep ? formatBytes(prep.file.size) : null
  const shareable = prep ? canShareFile(prep.file) : false

  const save = () => {
    if (!prep) return
    saveBlob(prep.file, prep.file.name)
    success()
    toast(t.saved(prep.file.name))
    onDone()
  }
  const share = async () => {
    if (!prep) return
    try {
      await shareFile(prep.file, prep.file.name)
      onDone()
    } catch (e) {
      if ((e as Error)?.name !== 'AbortError') toastError(t.shareFailed)
    }
  }
  const copy = async () => {
    if (!prep) return
    try {
      await copyText(prep.text)
      success()
      toast(t.copied)
      onDone()
    } catch {
      toastError(t.copyFailed)
    }
  }

  let summary: ReactNode = <Skeleton className="h-5 w-48" />
  if (failed) summary = <span className="text-danger">{t.exportFailed}</span>
  else if (prep && size)
    summary = fill(kind === 'backup' ? t.exportSummary(prep.sessions, prep.sets) : t.exportCsvSummary(prep.sets), {
      sessions: <Num value={prep.sessions} />,
      sets: <Num value={prep.sets} />,
      // Latin byte units stay one LTR run in Hebrew too ("458 KB").
      size: <Num value={`${formatNum(size.value)} ${size.unit}`} />,
    })

  return (
    <div className="flex flex-col gap-6">
      <div className="flex flex-col gap-1">
        <p className="truncate text-body font-medium text-ink">
          <bdi dir="ltr">{name}</bdi>
        </p>
        <p aria-live="polite" className="text-body text-ink-2">
          {summary}
        </p>
      </div>
      <div className="flex flex-col gap-2">
        <Button size="lg" block icon={<DownloadSimpleIcon weight="bold" />} disabled={!prep} onClick={save}>
          {t.saveFile}
        </Button>
        <div className={shareable ? 'grid grid-cols-2 gap-2' : 'grid'}>
          {shareable && (
            <Button variant="secondary" block icon={<ShareNetworkIcon />} disabled={!prep} onClick={() => void share()}>
              {t.share}
            </Button>
          )}
          <Button variant="secondary" block icon={<CopyIcon />} disabled={!prep} onClick={() => void copy()}>
            {t.copyText}
          </Button>
        </div>
        {native && <p className="text-caption text-ink-2">{t.nativeHint}</p>}
      </div>
    </div>
  )
}
