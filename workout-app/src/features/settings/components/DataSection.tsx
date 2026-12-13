/**
 * Settings › Data: export backup (JSON), import backup (a file, or text pasted
 * from a note), export CSV, storage status, and "delete all data". Import and
 * delete are the app's only ConfirmDialogs here; both name what is lost.
 */
import { useEffect, useRef, useState } from 'react'
import { useLocation } from 'wouter'
import { setSettings, useSettings } from '@/app/settings'
import { liveStates, putLiveStates } from '@/core/activities'
import { DISTANCE_UNIT_LABEL } from '@/core/distance'
import { exportBackup, importBackup, type Backup, type CheckedBackup, type ImportImpact } from '@/core/repo'
import { skipRest } from '@/features/timer/api'
import { fmtDate, getLocale, useLocale, useStrings } from '@/i18n'
import { success, warning } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { ConfirmDialog } from '@/ui/ConfirmDialog'
import { ArchiveIcon, ArrowCounterClockwiseIcon, DownloadSimpleIcon, ExportIcon, NoteIcon, TrashIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { formatNum, Num } from '@/ui/Num'
import { Skeleton } from '@/ui/Skeleton'
import { toast, toastError, toastUndo } from '@/ui/Toaster'
import {
  displayAfterImport,
  formatBytes,
  ImportError,
  parseBackupText,
  readFileText,
  readStorageStatus,
  requestPersist,
  reviewImport,
  wipeAllData,
  type BackupSummary,
  type ImportErrorCode,
  type StorageStatus,
} from '../backup'
import { db } from '@/core/db'
import { getLiveActivity } from '@/native/liveActivity'
import { watchMetricsKeep } from '@/core/tennisScore'
import { getWatchMetrics } from '@/native/watchMetrics'
import { getWorkoutSession } from '@/native/workoutSession'
import { relocalizePrograms } from '../relocalize'
import { fill } from '../rich'
import { LANGUAGE_NAMES, settingsStrings } from '../strings'
import { ExportSheet, type ExportKind } from './ExportSheet'
import { ImportTextSheet } from './ImportTextSheet'

export function DataSection() {
  const t = useStrings(settingsStrings)
  const locale = useLocale()
  const current = useSettings()
  const [, navigate] = useLocation()
  const fileRef = useRef<HTMLInputElement>(null)
  const [exportKind, setExportKind] = useState<ExportKind | null>(null)
  const [textOpen, setTextOpen] = useState(false)
  const [pending, setPending] = useState<{ backup: Backup; summary: BackupSummary; impact: ImportImpact; checked: CheckedBackup } | null>(null)
  const [error, setError] = useState<ImportErrorCode | 'write' | null>(null)
  const [deleteOpen, setDeleteOpen] = useState(false)
  const storage = useStorageStatus()

  /**
   * A checked backup (from a file or pasted text) → the confirm dialog, with what replace-all
   * removes from this phone (v3: activities, heart rate, routines the file does not hold).
   */
  const review = async (checked: CheckedBackup) => {
    const { summary, impact } = await reviewImport(checked.backup)
    setPending({ backup: checked.backup, summary, impact, checked })
  }

  const onFile = async (file: File | undefined) => {
    if (!file) return
    setError(null)
    try {
      await review(parseBackupText(await readFileText(file)))
    } catch (e) {
      warning()
      setError(e instanceof ImportError ? e.code : 'damaged')
    } finally {
      if (fileRef.current) fileRef.current.value = '' // the same file can be picked again
    }
  }

  /**
   * Replace all data with `backup`. The device keeps its own language, units and theme
   * (displayAfterImport); template programs written in the backup's language follow
   * the device's, as on a language switch.
   */
  const replaceWith = async (backup: Backup) => {
    skipRest() // a running rest timer belongs to a workout that is about to disappear
    void getWorkoutSession().stop().catch(() => undefined) // and so does the live-workout notification
    const device = { ...current, locale: getLocale() }
    const liveBefore = (await db.activities.filter((a) => a.endedAt == null).primaryKeys()) as string[]
    await importBackup(backup)
    // v3: the live activity's card goes when the file does not hold it live; the watch's stored
    // heart rate of workouts the file does not hold is dropped (Garmin 2b).
    const liveAfter = new Set((backup.data.activities ?? []).filter((a) => a.endedAt == null).map((a) => a.id))
    for (const id of liveBefore) if (!liveAfter.has(id)) void getLiveActivity().stop(id)
    // Tennis on the watch: a match's heart rate lives under its activity (or match) id.
    void getWatchMetrics().drop(watchMetricsKeep(backup.data.sessions.map((x) => x.id), backup.data.activities ?? []))
    const s = backup.data.settings.find((x) => x.id === 'app')
    const { patch } = displayAfterImport(device, s)
    await setSettings(patch)
    const from = s?.locale
    if (from && patch.locale && from !== patch.locale) await relocalizePrograms(from, patch.locale)
  }

  const restore = async () => {
    if (!pending) return
    const { backup, summary } = pending
    setPending(null)
    let before: Backup
    let pauses: Awaited<ReturnType<typeof liveStates>>
    try {
      // In-memory snapshot of what is replaced, so the import can be undone (v3: with the live
      // activity's pauses, which are device state and not in a backup).
      before = await exportBackup()
      pauses = await liveStates()
      await replaceWith(backup)
    } catch {
      warning()
      setError('write')
      return
    }
    success()
    toastUndo(
      t.importDone,
      () => {
        replaceWith(before)
          .then(() => putLiveStates(pauses))
          .then(
            () => toast(t.importUndone),
            () => toastError(t.importErrors.write),
          )
      },
      {
        duration: 10_000,
        description: fill(t.restoredSummary(summary.sessions, summary.sets), {
          sessions: <Num value={summary.sessions} />,
          sets: <Num value={summary.sets} />,
        }),
      },
    )
  }

  const deleteAll = async () => {
    skipRest()
    void getWorkoutSession().stop().catch(() => undefined)
    await wipeAllData()
    await setSettings({ locale: getLocale(), theme: 'system', units: 'kg' })
    toast(t.deleteAllDone)
    navigate('/onboarding', { replace: true })
  }

  const usage = storage?.usage != null ? formatBytes(storage.usage) : null

  return (
    <>
      <ListGroup
        title={t.data}
        footer={
          error ? (
            <span role="alert" className="text-danger">
              {fill(t.importErrors[error], {
                file: <bdi dir="ltr">spotter-backup-….json</bdi>,
                oldFile: <bdi dir="ltr">forma-backup-….json</bdi>,
              })}
            </span>
          ) : (
            t.dataFooter
          )
        }
      >
        <ListRow icon={<ExportIcon />} label={t.exportBackup} description={t.exportBackupHelp} onClick={() => setExportKind('backup')} />
        <ListRow
          icon={<ArrowCounterClockwiseIcon />}
          label={t.importBackup}
          description={t.importBackupHelp}
          onClick={() => {
            setError(null)
            fileRef.current?.click()
          }}
        />
        <ListRow
          icon={<NoteIcon />}
          label={t.importText}
          description={t.importTextHelp}
          onClick={() => {
            setError(null)
            setTextOpen(true)
          }}
        />
        <ListRow icon={<DownloadSimpleIcon />} label={t.exportCsv} description={t.exportCsvHelp} onClick={() => setExportKind('csv')} />
        <ListRow
          icon={<ArchiveIcon />}
          label={t.storage}
          description={
            storage === null ? (
              <Skeleton className="mt-1 h-3.5 w-40" />
            ) : storage.persisted == null ? (
              t.storageUnknown
            ) : storage.persisted ? (
              t.storageProtected
            ) : (
              // "Protect the data" belongs to this row: under its line, aligned with its label.
              <span className="flex flex-col items-start gap-2 pb-1">
                <span>{t.storageUnprotected}</span>
                {storage.canPersist && (
                  <Button
                    variant="secondary"
                    size="md"
                    className="h-auto! min-h-11 max-w-full whitespace-normal! py-2"
                    onClick={() => void storage.protect()}
                  >
                    {t.protect}
                  </Button>
                )}
                {storage.denied && <span className="text-ink-2">{t.protectFailed}</span>}
              </span>
            )
          }
          detail={storage === null ? undefined : usage ? <Num value={`${formatNum(usage.value)} ${usage.unit}`} /> : undefined}
        />
      </ListGroup>

      <ListGroup>
        <ListRow icon={<TrashIcon />} label={t.deleteAll} destructive onClick={() => setDeleteOpen(true)} />
      </ListGroup>

      <input
        ref={fileRef}
        type="file"
        accept=".json,application/json,.txt,text/plain"
        className="sr-only"
        tabIndex={-1}
        aria-hidden
        data-testid="backup-file"
        onChange={(e) => void onFile(e.target.files?.[0])}
      />

      <ExportSheet kind={exportKind} onClose={() => setExportKind(null)} />

      <ImportTextSheet
        open={textOpen}
        onOpenChange={setTextOpen}
        onBackup={(checked) => {
          setTextOpen(false)
          review(checked).catch(() => {
            warning()
            setError('damaged')
          })
        }}
      />

      <ConfirmDialog
        open={pending != null}
        onOpenChange={(o) => !o && setPending(null)}
        title={t.importTitle}
        description={
          pending ? (
            <>
              {fill(t.importBody(pending.summary.sessions, pending.summary.sets, pending.summary.programs), {
                date: fmtDate(pending.summary.exportedAt, locale, { day: 'numeric', month: 'short', year: 'numeric' }),
                sessions: <Num value={pending.summary.sessions} />,
                sets: <Num value={pending.summary.sets} />,
                programs: <Num value={pending.summary.programs} />,
              })}
              {pending.summary.activities > 0 && (
                <span className="mt-2 block">
                  {fill(t.importActivities(pending.summary.activities), { n: <Num value={pending.summary.activities} /> })}
                </span>
              )}
              {pending.impact.activitiesRemoved > 0 && (
                <span className="mt-2 block font-medium text-ink" data-testid="import-removes">
                  {fill(t.importRemovesActivities(pending.impact.activitiesRemoved), { n: <Num value={pending.impact.activitiesRemoved} /> })}
                  {pending.impact.liveActivityRemoved && <> {t.importRemovesLive}</>}
                </span>
              )}
              {pending.impact.heartRateRemoved > 0 && (
                <span className="mt-2 block">
                  {fill(t.importRemovesHeartRate(pending.impact.heartRateRemoved), { n: <Num value={pending.impact.heartRateRemoved} /> })}
                </span>
              )}
              {pending.impact.routinesRemoved > 0 && (
                <span className="mt-2 block">
                  {fill(t.importRemovesRoutines(pending.impact.routinesRemoved), { n: <Num value={pending.impact.routinesRemoved} /> })}
                </span>
              )}
              {pending.checked.droppedSets > 0 && (
                <span className="mt-2 block">{fill(t.importDropped(pending.checked.droppedSets), { n: <Num value={pending.checked.droppedSets} /> })}</span>
              )}
              {/* v3 (V3-SPEC §4.4): what the file's own repairs change, next to the dropped sets. */}
              {(['duplicateActivities', 'clearedActivityLinks', 'droppedHeartRate', 'clearedAfterSession', 'droppedTennisFields'] as const).map((k) =>
                pending.checked[k] > 0 ? (
                  <span key={k} className="mt-2 block">
                    {fill(t.importRepairs[k](pending.checked[k]), { n: <Num value={pending.checked[k]} /> })}
                  </span>
                ) : null,
              )}
              <span className="mt-2 block">
                {current.onboarded
                  ? fill(t.importKeeps, {
                      language: <bdi lang={current.locale}>{LANGUAGE_NAMES[current.locale]}</bdi>,
                      // v3: the distance unit is kept too (settings/backup DISPLAY_KEYS).
                      units: `${t.unitShort[current.units]}, ${DISTANCE_UNIT_LABEL[current.distanceUnit][locale]}`,
                    })
                  : t.importTakesDisplay}
              </span>
            </>
          ) : undefined
        }
        confirmLabel={t.importConfirm}
        onConfirm={restore}
      />

      <ConfirmDialog
        open={deleteOpen}
        onOpenChange={setDeleteOpen}
        title={t.deleteAllTitle}
        description={t.deleteAllBody}
        confirmLabel={t.deleteAll}
        onConfirm={deleteAll}
      />
    </>
  )
}

function useStorageStatus(): (StorageStatus & { denied: boolean; protect: () => Promise<void> }) | null {
  const [status, setStatus] = useState<StorageStatus | null>(null)
  const [denied, setDenied] = useState(false)
  useEffect(() => {
    let alive = true
    readStorageStatus()
      .then((s) => alive && setStatus(s))
      .catch(() => alive && setStatus({ persisted: null, usage: null, canPersist: false }))
    return () => {
      alive = false
    }
  }, [])
  if (!status) return null
  return {
    ...status,
    denied,
    protect: async () => {
      const ok = await requestPersist()
      setDenied(!ok)
      setStatus(await readStorageStatus())
    },
  }
}
