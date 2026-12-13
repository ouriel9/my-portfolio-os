import { useState } from 'react'
import pkgRaw from '../../../../package.json?raw'
import { useDebugTaps } from '@/features/timer/WorkoutCardSettings'
import { useStrings } from '@/i18n'
import { BookOpenTextIcon, InfoIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { settingsStrings } from '../strings'

/** App version, read from package.json at build time. */
export const APP_VERSION: string = (() => {
  try {
    return String(JSON.parse(pkgRaw).version ?? '')
  } catch {
    return ''
  }
})()

/** Credits: open-source projects and the Garmin SDK (names and licences are not translated). */
const CREDITS: Array<[name: string, licence: string]> = [
  ['Noto Sans Hebrew', 'SIL OFL 1.1'],
  ['Phosphor Icons', 'MIT'],
  ['three.js', 'MIT'],
  ['three-stdlib', 'MIT'],
  ['React', 'MIT'],
  ['React Three Fiber, drei', 'MIT'],
  ['Base UI', 'MIT'],
  ['Dexie.js', 'Apache 2.0'],
  ['Motion', 'MIT'],
  ['Sonner', 'MIT'],
  ['Number Flow', 'MIT'],
  ['d3-shape', 'ISC'],
  ['wouter', 'Unlicense'],
  ['Zustand', 'MIT'],
  ['Tailwind CSS', 'MIT'],
  ['Capacitor', 'MIT'],
  ['Capacitor Keep Awake', 'MIT'],
  ['Workbox', 'MIT'],
  // Not open source: bundled in the Android APK under Garmin's own terms (its Maven POM's licence).
  ['Garmin Connect IQ Mobile SDK', 'Connect IQ SDK License'],
]

export function AboutSection() {
  const t = useStrings(settingsStrings)
  const [open, setOpen] = useState(false)
  // v3 (V3-WORKOUT-UX §4.21): 7 taps on the version toggle the hidden "force the Live Update" switch.
  const versionTap = useDebugTaps()
  return (
    <>
      <ListGroup title={t.about} footer={t.privacy}>
        <ListRow icon={<InfoIcon />} label={t.version} detail={<Num value={`Spotter ${APP_VERSION}`} />} onClick={versionTap} />
        <ListRow icon={<BookOpenTextIcon />} label={t.licences} chevron onClick={() => setOpen(true)} />
      </ListGroup>
      <Sheet open={open} onOpenChange={setOpen} title={t.licences} description={t.licencesHelp}>
        <ListGroup insetDividers={false} footer={t.demosCredit}>
          {CREDITS.map(([name, licence]) => (
            <ListRow key={name} size="md" label={<bdi>{name}</bdi>} detail={<bdi>{licence}</bdi>} />
          ))}
        </ListGroup>
      </Sheet>
    </>
  )
}
