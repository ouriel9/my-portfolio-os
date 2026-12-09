/**
 * v3 (b, phase 2a): Settings › "Import from Garmin" (V3-SPEC §10.2 row 22, the import part): the
 * Health Connect row (status, last import, the types added automatically) opens /settings/imports;
 * the file row opens the FIT / ZIP picker at once. On Android 13 or lower a line says Garmin's sharing
 * needs Android 14 and points to the file route.
 *
 * `GarminImportRows` are the bare rows, for a group that holds the watch rows as well (row 22 puts
 * them under "Watch and controls"); `GarminImportSection` is the rows in their own group.
 */
import { routes } from '@/app/routes'
import { useStrings } from '@/i18n'
import { HeartbeatIcon, UploadSimpleIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { useHcStatus, useImportCursor } from '../hooks'
import { isOldAndroid } from '../status'
import { importStrings } from '../strings'
import { HcStatusText, useAutoLine, useFileImport, useHcState } from './shared'

export function GarminImportRows({ input }: { input: ReturnType<typeof useFileImport> }) {
  const t = useStrings(importStrings)
  const { status } = useHcStatus()
  const cursor = useImportCursor()
  const state = useHcState(status, cursor)
  const autoLine = useAutoLine()
  const working = state === 'connected' || state === 'error'
  return (
    <>
      <ListRow
        icon={<HeartbeatIcon />}
        label={t.hcRow}
        description={
          <>
            <span className="block">
              <HcStatusText state={state} cursor={cursor} />
            </span>
            {working && <span className="block">{autoLine}</span>}
          </>
        }
        href={routes.imports}
      />
      <ListRow
        icon={<UploadSimpleIcon />}
        label={input.busy ? t.reading : t.fileRow}
        description={t.fileRowHelp}
        disabled={input.busy}
        onClick={input.pick}
      />
    </>
  )
}

export function GarminImportSection() {
  const t = useStrings(importStrings)
  const file = useFileImport()
  const { status } = useHcStatus()
  return (
    <>
      <ListGroup title={t.group} footer={isOldAndroid(status) ? t.oldAndroid : undefined}>
        <GarminImportRows input={file} />
      </ListGroup>
      {file.input}
    </>
  )
}
