/**
 * 3.1.0 (V3-SPEC §18.5): "Tennis with heart rate", the setup check. A row in Settings › "Watch and
 * controls" (and a link on a tennis entry without a heart-rate effort) opens a sheet with one line per
 * thing the effort from heart rate needs; each missing line says what to do, and the ones Spotter can
 * fix are fixed right there (tennis added automatically, the profile's heart rate).
 *
 * Every line carries a word for its state (ready / approximate / missing), so colour and the icon are
 * never the only cue.
 */
import { useState, type ReactNode } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { routes } from '@/app/routes'
import { setSettings, useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { fmtDate, useLocale, useStrings } from '@/i18n'
import { hrEffortStrings } from '@/features/activities/hrEffortStrings'
import { Interp } from '@/features/programs/components/Interp'
import { ProfileNumberSheet, type ProfileNumberField } from '@/features/settings/components/ProfileSection'
import { CheckCircleIcon, InfoIcon, TennisBallIcon, WarningCircleIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { useHcStatus, useImportCursor } from '../hooks'
import { isOldAndroid } from '../status'
import { setupSummary, tennisHrChecks, type SetupCheck, type SetupState } from '../tennisSetup'
import { useHcState } from './shared'

/** The newest imported tennis entry and whether its heart rate arrived (undefined while reading, null when none). */
function useLastImportedTennis(): { startedAt: number; hasHr: boolean } | null | undefined {
  return useLiveQuery(async () => {
    const last = await db.activities
      .orderBy('startedAt')
      .reverse()
      // Tennis on the watch (design §5.7): a Spotter match counts too; its heart rate arrives live or with the import.
      .filter((a) => a.type === 'tennis' && a.endedAt != null && (a.source === 'health-connect' || a.source === 'fit' || !!a.tennis?.watch))
      .first()
    if (!last) return null
    return { startedAt: last.startedAt, hasHr: (await db.heartRate.where('ownerId').equals(last.id).count()) > 0 }
  }, [])
}

/** The checks, live. */
export function useTennisHrChecks(): SetupCheck[] {
  const s = useSettings()
  const { status } = useHcStatus()
  const cursor = useImportCursor()
  const hc = useHcState(status, cursor)
  const lastTennis = useLastImportedTennis()
  return tennisHrChecks({
    hc,
    oldAndroid: isOldAndroid(status),
    granted: status?.granted ?? [],
    auto: s.healthConnectImport.auto,
    profile: s.profile,
    lastTennis,
  })
}

/** The one-line status of the settings row. */
export function useSetupLine(checks: readonly SetupCheck[]): string {
  const t = useStrings(hrEffortStrings)
  const sum = setupSummary(checks)
  if (sum.missing) return t.setupMissing(sum.missing)
  if (sum.checking) return t.stateChecking
  return sum.approx ? t.setupReadyApprox : t.setupReady
}

/** Settings › "Watch and controls": the row that opens the check. */
export function TennisHrSetupRow() {
  const t = useStrings(hrEffortStrings)
  const checks = useTennisHrChecks()
  const line = useSetupLine(checks)
  const [open, setOpen] = useState(false)
  return (
    <>
      <ListRow icon={<TennisBallIcon />} label={t.setupRow} description={line} chevron onClick={() => setOpen(true)} />
      <TennisHrSetupSheet open={open} onOpenChange={setOpen} checks={checks} />
    </>
  )
}

const STATE_ICON: Record<SetupState, ReactNode> = {
  ok: <CheckCircleIcon weight="fill" className="text-success" />,
  approx: <InfoIcon className="text-ink-2" />,
  missing: <WarningCircleIcon weight="fill" className="text-skip" />,
  checking: <InfoIcon className="text-ink-3" />,
  none: <InfoIcon className="text-ink-3" />,
}

/** The sheet itself (Settings, and a tennis entry without a heart-rate effort). */
export function TennisHrSetupSheet({ open, onOpenChange, checks: given }: { open: boolean; onOpenChange: (open: boolean) => void; checks?: SetupCheck[] }) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={<SheetTitle />} fullHeight>
      {open && (given ? <SetupBody checks={given} /> : <LiveSetupBody />)}
    </Sheet>
  )
}

function SheetTitle() {
  return <>{useStrings(hrEffortStrings).setupTitle}</>
}

function LiveSetupBody() {
  return <SetupBody checks={useTennisHrChecks()} />
}

function SetupBody({ checks }: { checks: readonly SetupCheck[] }) {
  const t = useStrings(hrEffortStrings)
  const locale = useLocale()
  const s = useSettings()
  const [field, setField] = useState<ProfileNumberField | null>(null)
  const stateWord: Record<SetupState, string> = { ok: t.stateOk, approx: t.stateApprox, missing: t.stateMissing, checking: t.stateChecking, none: t.stateNone }
  const date = (at: number) => fmtDate(at, locale, { weekday: 'short', day: 'numeric', month: 'short' })
  const bpm = (v: number | undefined) => <Num value={v ?? null} unit={t.bpm} />

  const row = (c: SetupCheck): ReactNode => {
    const common = { icon: STATE_ICON[c.state], detail: <span className={c.state === 'missing' ? 'text-ink' : undefined}>{stateWord[c.state]}</span> }
    switch (c.id) {
      case 'sharing': {
        const text =
          c.detail === 'ok'
            ? t.sharingOk
            : c.detail === 'web'
              ? t.sharingWeb
              : c.detail === 'old-android'
                ? t.sharingOld
                : c.detail === 'not-connected'
                  ? t.sharingNotConnected
                  : c.detail === 'off'
                    ? t.sharingOff
                    : c.detail === 'error'
                      ? t.sharingError
                      : c.detail === 'checking'
                        ? t.stateChecking
                        : t.sharingInstall
        return <ListRow key={c.id} {...common} label={t.sharing} description={text} href={c.detail === 'web' || c.detail === 'checking' ? undefined : routes.imports} />
      }
      case 'hr-read':
        return <ListRow key={c.id} {...common} label={t.hrRead} description={c.state === 'ok' ? t.hrReadOk : t.hrReadMissing} href={c.state === 'ok' ? undefined : routes.imports} />
      case 'auto':
        return (
          <ListRow
            key={c.id}
            icon={STATE_ICON[c.state]}
            label={t.auto}
            description={c.state === 'ok' ? t.autoOk : t.autoMissing}
            switch={{
              checked: c.state === 'ok',
              onCheckedChange: (on) => {
                const auto = s.healthConnectImport.auto.filter((x) => x !== 'tennis')
                void setSettings({ healthConnectImport: { ...s.healthConnectImport, auto: on ? [...auto, 'tennis'] : auto } })
              },
            }}
          />
        )
      case 'last':
        return (
          <ListRow
            key={c.id}
            {...common}
            label={t.last}
            description={
              c.detail === 'with-hr' ? t.lastOk(date(c.value!)) : c.detail === 'without-hr' ? t.lastNoHr(date(c.value!)) : c.detail === 'none' ? t.lastNone : t.stateChecking
            }
          />
        )
      case 'max':
        return (
          <ListRow
            key={c.id}
            {...common}
            label={t.maxHr}
            description={c.detail === 'own' ? <Interp text={t.maxOwn} values={{ v: bpm(c.value) }} /> : c.detail === 'age' ? <Interp text={t.maxAge} values={{ v: bpm(c.value) }} /> : t.maxMissing}
            chevron
            onClick={() => setField('maxHr')}
          />
        )
      case 'rest':
        return (
          <ListRow
            key={c.id}
            {...common}
            label={t.restHr}
            description={
              c.detail === 'own' ? (
                <Interp text={t.restOwn} values={{ v: bpm(c.value) }} />
              ) : c.detail === 'ignored' ? (
                <Interp text={t.restIgnored} values={{ v: bpm(c.value) }} />
              ) : c.detail === 'too-close' ? (
                <Interp text={t.restTooClose} values={{ v: bpm(c.value) }} />
              ) : (
                t.restMissing
              )
            }
            chevron
            onClick={() => setField(c.detail === 'ignored' ? 'maxHr' : 'restingHr')}
          />
        )
    }
  }

  return (
    <>
      <p className="mb-3 text-body text-ink-2">{t.setupIntro}</p>
      <ListGroup footer={t.chestStrap}>{checks.map(row)}</ListGroup>
      {field && <ProfileNumberSheet field={field} open onOpenChange={(o) => !o && setField(null)} />}
    </>
  )
}
