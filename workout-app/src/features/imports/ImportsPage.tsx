/**
 * /settings/imports — "Import from Garmin" (V3-SPEC §7.5, §7.6, §10.2 rows 22–23): Health Connect's
 * status and the switch that turns the import on (through the rationale sheet and Health Connect's
 * permission screen), "Import now", the types added without review, walks, the links to Health
 * Connect and Garmin Connect, and the FIT / ZIP file route with what the last file held.
 */
import { useState } from 'react'
import { routes } from '@/app/routes'
import { setSettings, useSettings } from '@/app/settings'
import { ACTIVITY_CATALOG } from '@/data/activities'
import type { ActivityTypeId } from '@/core/types'
import { useLocale, useStrings } from '@/i18n'
import { getHealthConnect } from '@/native/healthConnect'
import { Chip, ChipGroup } from '@/ui/Chip'
import {
  ArrowClockwiseIcon,
  ArrowSquareOutIcon,
  DownloadSimpleIcon,
  GearIcon,
  HeartbeatIcon,
  InfoIcon,
  PersonSimpleIcon,
  UploadSimpleIcon,
  WarningCircleIcon,
  WatchIcon,
} from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { PageHeader } from '@/ui/PageHeader'
import { Counted, HcStatusText, useConnect, useFileImport, useHcState, useImportNow } from './components/shared'
import { PermissionSheet } from './components/PermissionSheet'
import { useHcStatus, useImportCursor, useInbox } from './hooks'
import { isOldAndroid } from './status'
import { importStrings } from './strings'

export default function ImportsPage() {
  const t = useStrings(importStrings)
  const locale = useLocale()
  const s = useSettings()
  const cfg = s.healthConnectImport
  const { status, refresh } = useHcStatus()
  const cursor = useImportCursor()
  const inbox = useInbox()
  const state = useHcState(status, cursor)
  const { running, run } = useImportNow()
  const { connect, note } = useConnect(refresh)
  const file = useFileImport()
  const [sheet, setSheet] = useState(false)

  const granted = state === 'off' || state === 'connected' || state === 'error'
  const switchable = state === 'not-connected' || granted
  const on = cfg.enabled && granted
  const toggle = (v: boolean) => {
    if (!v) return void setSettings({ healthConnectImport: { ...cfg, enabled: false } })
    if (!granted) return setSheet(true)
    void setSettings({ healthConnectImport: { ...cfg, enabled: true } }).then(() => run())
  }
  const setAuto = (type: ActivityTypeId) => {
    const auto = cfg.auto.includes(type) ? cfg.auto.filter((x) => x !== type) : [...cfg.auto, type]
    void setSettings({ healthConnectImport: { ...cfg, auto } })
  }
  const open = (target: 'settings' | 'store' | 'garmin') => void getHealthConnect().open({ target }).catch(() => undefined)
  const missingHr = on && !!status && !status.granted.includes('heartRate')
  const pending = inbox?.review.length ?? 0
  const counts = cursor?.lastCounts
  const report = file.report

  return (
    <>
      <PageHeader title={t.title} back={routes.settings} />
      <div className="flex flex-col gap-6 pb-6">
        <ListGroup title={t.hcGroup} footer={isOldAndroid(status) ? t.oldAndroid : on ? t.autoImportHelp : t.hcHelp}>
          <ListRow
            icon={<HeartbeatIcon />}
            label={t.hcRow}
            description={<HcStatusText state={state} cursor={cursor} />}
            disabled={!switchable}
            switch={{ checked: on, onCheckedChange: toggle }}
          />
          {on && (
            <ListRow
              icon={<ArrowClockwiseIcon />}
              label={running ? t.importing : t.importNow}
              description={
                cursor?.lastRunAt && counts ? (
                  <>
                    {t.lastRun}: <Counted text={t.counts(counts.added, counts.queued)} a={counts.added} q={counts.queued} />
                  </>
                ) : undefined
              }
              disabled={running}
              onClick={() => void run()}
            />
          )}
          {state === 'error' && cursor?.lastError && <ListRow icon={<WarningCircleIcon />} label={t.errors[cursor.lastError] ?? t.errors.FAILED} />}
          {note === 'denied' && <ListRow icon={<WarningCircleIcon />} label={t.permDenied} />}
          {note === 'sideload' && <ListRow icon={<WarningCircleIcon />} label={t.permSideload} />}
          {(note === 'missing-hr' || missingHr) && <ListRow icon={<InfoIcon />} label={t.missingHr} />}
          {state === 'not-installed' && <ListRow icon={<DownloadSimpleIcon />} label={t.install} trailing={<External />} onClick={() => open('store')} />}
          {state === 'update' && <ListRow icon={<DownloadSimpleIcon />} label={t.update} trailing={<External />} onClick={() => open('store')} />}
          {status?.native && status.sdk === 'available' && (
            <ListRow icon={<GearIcon />} label={t.hcSettings} trailing={<External />} onClick={() => open('settings')} />
          )}
          {status?.native && status.garminInstalled && (
            <ListRow icon={<WatchIcon />} label={t.garminApp} trailing={<External />} onClick={() => open('garmin')} />
          )}
        </ListGroup>

        {granted && (
          <ListGroup title={t.autoTypes} footer={t.autoTypesHelp}>
            <li className="px-4 py-3">
              <ChipGroup label={t.autoTypes}>
                {Object.values(ACTIVITY_CATALOG).map((d) => (
                  <Chip key={d.id} selected={cfg.auto.includes(d.id)} onToggle={() => setAuto(d.id)}>
                    {d.name[locale]}
                  </Chip>
                ))}
              </ChipGroup>
            </li>
            <ListRow
              icon={<PersonSimpleIcon />}
              label={t.walks}
              description={t.walksHelp}
              switch={{ checked: cfg.walks, onCheckedChange: (walks) => void setSettings({ healthConnectImport: { ...cfg, walks } }) }}
            />
          </ListGroup>
        )}

        <ListGroup title={t.fileGroup} footer={t.fileHelp}>
          <ListRow icon={<UploadSimpleIcon />} label={file.busy ? t.reading : t.choose} disabled={file.busy} onClick={file.pick} />
          {report && (
            <ListRow
              icon={<InfoIcon />}
              label={<Counted text={t.fileFound(report.found)} n={report.found} />}
              description={
                report.found > 0 ? (
                  <>
                    <Counted text={t.counts(report.result.added.length, report.result.queued)} a={report.result.added.length} q={report.result.queued} />
                    {report.result.merged.length > 0 && (
                      <>
                        {' · '}
                        <Counted text={t.mergedLine(report.result.merged.length)} n={report.result.merged.length} />
                      </>
                    )}
                    {report.result.backfilled.length > 0 && (
                      <>
                        {' · '}
                        <Counted text={t.backfilledLine(report.result.backfilled.length)} n={report.result.backfilled.length} />
                      </>
                    )}
                  </>
                ) : undefined
              }
            />
          )}
          {report?.partial.length ? <ListRow icon={<InfoIcon />} label={t.partial} description={<FileNames names={report.partial} />} /> : null}
          {report?.problems.map((p, i) => (
            <ListRow key={`${p.name}-${i}`} icon={<WarningCircleIcon />} label={t.problems[p.problem] ?? t.readFailed} description={<FileNames names={[p.name]} />} />
          ))}
        </ListGroup>
        {file.input}

        {pending > 0 && (
          <ListGroup>
            <ListRow label={<Counted text={t.pendingInHistory(pending)} n={pending} />} description={t.pendingHelp} href={routes.history} />
          </ListGroup>
        )}

        <p className="px-4 text-caption text-ink-3">{t.privacy}</p>
      </div>

      <PermissionSheet open={sheet} onOpenChange={setSheet} historyAvailable={!!status?.historyAvailable} onContinue={() => void connect(status)} />
    </>
  )
}

/** Opens another app. */
function External() {
  return <ArrowSquareOutIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
}

/** File names stay in their own direction inside Hebrew text. */
function FileNames({ names }: { names: string[] }) {
  return (
    <>
      {names.map((n, i) => (
        <bdi key={`${n}-${i}`} dir="ltr" className="break-all">
          {i > 0 ? ', ' : ''}
          {n}
        </bdi>
      ))}
    </>
  )
}
