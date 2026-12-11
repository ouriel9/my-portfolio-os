/**
 * v3 (b, phase 2a): pieces the import screens share: the Health Connect status line, the "Added
 * automatically" list, "Import now" with its announcement, the connect flow behind the permission
 * sheet, and the FIT / ZIP file picker.
 */
import { useCallback, useRef, useState, type ChangeEvent, type ReactNode } from 'react'
import { Capacitor } from '@capacitor/core'
import { setSettings, useSettings } from '@/app/settings'
import type { HcImportCursor } from '@/core/importCursor'
import { ACTIVITY_CATALOG } from '@/data/activities'
import { useLocale, useStrings } from '@/i18n'
import { getHealthConnect, type HcStatus } from '@/native/healthConnect'
import { Interp } from '@/features/programs/components/Interp'
import { Num } from '@/ui/Num'
import { toast, toastError } from '@/ui/Toaster'
import type { FileImportReport } from '../fileImport'
import type { HcRunOutcome } from '../healthConnectRun'
import { agoParts } from '../hooks'
import { hcState, type HcState } from '../status'
import { importStrings } from '../strings'
import { useAnnounce } from './announce'

export { useAnnounce }

/** "5 min ago", "yesterday": the number is a <Num>. */
export function Ago({ at, now = Date.now() }: { at: number; now?: number }) {
  const t = useStrings(importStrings)
  const { unit, n } = agoParts(at, now)
  const text = unit === 'now' ? t.agoNow : unit === 'min' ? t.agoMin(n) : unit === 'hours' ? t.agoHours(n) : t.agoDays(n)
  return <Interp text={text} values={{ n: <Num value={n} /> }} />
}

/** A count sentence with `{n}` / `{a}` / `{q}` slots filled by <Num>. */
export function Counted({ text, n, a, q }: { text: string; n?: number; a?: number; q?: number }) {
  return (
    <Interp
      text={text}
      values={{
        ...(n != null ? { n: <Num value={n} /> } : {}),
        ...(a != null ? { a: <Num value={a} /> } : {}),
        ...(q != null ? { q: <Num value={q} /> } : {}),
      }}
    />
  )
}

/** The status words of a Health Connect state (row 22). */
export function HcStatusText({ state, cursor }: { state: HcState; cursor: HcImportCursor | undefined }): ReactNode {
  const t = useStrings(importStrings)
  switch (state) {
    case 'checking':
      return t.statusChecking
    case 'web':
      return t.statusAndroidOnly
    case 'not-installed':
      return t.statusNotInstalled
    case 'update':
      return t.statusNeedsUpdate
    case 'unavailable':
      return t.statusUnavailable
    case 'not-connected':
      return t.statusNotConnected
    case 'off':
      return t.statusOff
    case 'error':
      return t.statusError
    case 'connected':
      return cursor?.lastRunAt ? <Interp text={t.statusConnectedAgo} values={{ ago: <Ago at={cursor.lastRunAt} /> }} /> : t.statusConnected
  }
}

/** "Added automatically: run, treadmill, tennis" (catalog order). */
export function useAutoLine(): string {
  const t = useStrings(importStrings)
  const locale = useLocale()
  const { auto } = useSettings().healthConnectImport
  const names = Object.values(ACTIVITY_CATALOG)
    .filter((d) => auto.includes(d.id))
    .map((d) => (locale === 'en' ? d.name.en.toLowerCase() : d.name[locale]))
  return names.length ? t.autoLine(names.join(', ')) : t.autoNone
}

/** The state of Health Connect for the screens. */
export function useHcState(status: HcStatus | null, cursor: HcImportCursor | undefined): HcState {
  const { healthConnectImport } = useSettings()
  return hcState(status, healthConnectImport, cursor)
}

/** "Import now" (and the run after connecting): runs, then announces. */
export function useImportNow() {
  const t = useStrings(importStrings)
  const announce = useAnnounce()
  const [running, setRunning] = useState(false)
  const run = useCallback(async (): Promise<HcRunOutcome | null> => {
    setRunning(true)
    try {
      const { runHealthConnectImport } = await import('../healthConnectRun')
      const o = await runHealthConnectImport({ force: true })
      if (o.status === 'done') announce(o.result)
      else if (o.status === 'failed') toastError(t.errors[o.code] ?? t.errors.FAILED)
      else if (o.status === 'skipped' && o.reason === 'no-permission') toastError(t.errors.PERMISSION)
      else if (o.status === 'skipped' && o.reason === 'unavailable') toastError(t.errors.UNAVAILABLE)
      return o
    } catch {
      toastError(t.errors.FAILED)
      return null
    } finally {
      setRunning(false)
    }
  }, [announce, t])
  return { running, run }
}

export type ConnectNote = 'denied' | 'sideload' | 'missing-hr' | null

/**
 * The connect flow after the rationale sheet: Health Connect's own permission screen, then (when the
 * workouts read was allowed) the import turns on and runs once.
 */
export function useConnect(refresh: () => Promise<HcStatus>) {
  const t = useStrings(importStrings)
  const s = useSettings()
  const { run } = useImportNow()
  const [note, setNote] = useState<ConnectNote>(null)
  const connect = useCallback(
    async (status: HcStatus | null) => {
      setNote(null)
      let granted: string[]
      try {
        granted = (await getHealthConnect().requestAccess({ history: !!status?.historyAvailable })).granted
      } catch {
        setNote('sideload')
        return
      }
      await refresh()
      if (!granted.includes('exercise')) {
        setNote('denied')
        return
      }
      setNote(granted.includes('heartRate') ? null : 'missing-hr')
      await setSettings({ healthConnectImport: { ...s.healthConnectImport, enabled: true } })
      toast(t.permDone)
      await run()
    },
    [refresh, run, s.healthConnectImport, t],
  )
  return { connect, note, setNote }
}

/** File input `accept`: the web picker filters by extension; Android's picker gets no filter (a .fit has no MIME type there). */
const WEB_ACCEPT = '.fit,.FIT,.zip,.ZIP,application/zip,application/vnd.ant.fit'

/**
 * The FIT / ZIP picker: a hidden <input type=file> (Android's file chooser in the app) and `pick()`.
 * The decoder and the inflate library load only once a file is picked.
 */
export function useFileImport() {
  const t = useStrings(importStrings)
  const announce = useAnnounce()
  const ref = useRef<HTMLInputElement>(null)
  const [busy, setBusy] = useState(false)
  const [report, setReport] = useState<FileImportReport | null>(null)

  const onChange = async (e: ChangeEvent<HTMLInputElement>) => {
    const files = Array.from(e.target.files ?? [])
    e.target.value = ''
    if (!files.length) return
    setBusy(true)
    try {
      const { importFiles } = await import('../fileImport')
      const r = await importFiles(files)
      setReport(r)
      if (r.found) announce(r.result)
      else if (r.problems.length) toastError(t.problems[r.problems[0].problem] ?? t.readFailed)
      else toast(t.doneToast(0, 0))
    } catch {
      toastError(t.readFailed)
    } finally {
      setBusy(false)
    }
  }

  let native = false
  try {
    native = Capacitor.isNativePlatform()
  } catch {
    native = false
  }
  const input = (
    <input
      ref={ref}
      type="file"
      multiple
      hidden
      data-testid="fit-file-input"
      accept={native ? undefined : WEB_ACCEPT}
      onChange={(e) => void onChange(e)}
    />
  )
  return { input, pick: () => ref.current?.click(), busy, report }
}
