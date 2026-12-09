/**
 * v3 (b, phase 2a): the files of an import pick (V3-SPEC §7.6). A `.fit` is used as it is; a `.zip`
 * (Garmin Connect web's "Export Original", or a folder of activities zipped on a computer) is unpacked
 * with fflate and every `.fit` inside it is used. Anything else is reported, never guessed at.
 * Pure (no DOM): the caller reads the picked files into bytes.
 */
import { unzipSync } from 'fflate'
import { isFit } from './decode'

/** Garmin's exports are small; these caps keep a hostile or wrong zip from exhausting memory. */
export const MAX_ENTRY_BYTES = 32 * 1024 * 1024
export const MAX_ZIP_BYTES = 128 * 1024 * 1024
export const MAX_ENTRIES = 500
/**
 * A picked file larger than this is refused before it is read (the whole file would be held in
 * memory: a full Garmin account export or a video picked by mistake runs to gigabytes).
 */
export const MAX_PICK_BYTES = MAX_ZIP_BYTES

export interface PickedFit {
  /** The file name, or "archive.zip › name.fit" for an entry. */
  name: string
  bytes: Uint8Array
}

export type PickProblem = 'unsupported' | 'bad-zip' | 'no-fit-in-zip' | 'too-large'

export interface PickResult {
  files: PickedFit[]
  problems: { name: string; problem: PickProblem }[]
}

/** True for the zip local-file signature (PK 3 4) or an empty archive (PK 5 6). */
export function isZip(bytes: Uint8Array): boolean {
  return bytes.length >= 4 && bytes[0] === 0x50 && bytes[1] === 0x4b && ((bytes[2] === 3 && bytes[3] === 4) || (bytes[2] === 5 && bytes[3] === 6))
}

const fitName = (n: string) => /\.fit$/i.test(n) && !n.split('/').some((p) => p === '__MACOSX' || p.startsWith('._'))
const baseName = (n: string) => n.split('/').pop() || n

/** The FIT files in one picked file (by content: the name's extension is only a hint). */
export function fitFilesIn(name: string, bytes: Uint8Array): PickResult {
  if (isFit(bytes)) return bytes.length > MAX_ENTRY_BYTES ? { files: [], problems: [{ name, problem: 'too-large' }] } : { files: [{ name, bytes }], problems: [] }
  if (!isZip(bytes)) return { files: [], problems: [{ name, problem: 'unsupported' }] }
  let total = 0
  let count = 0
  let tooLarge = false
  let entries: Record<string, Uint8Array>
  try {
    entries = unzipSync(bytes, {
      filter: (f) => {
        if (!fitName(f.name)) return false
        count++
        total += f.originalSize
        if (f.originalSize > MAX_ENTRY_BYTES || total > MAX_ZIP_BYTES || count > MAX_ENTRIES) {
          tooLarge = true
          return false
        }
        return true
      },
    })
  } catch {
    return { files: [], problems: [{ name, problem: 'bad-zip' }] }
  }
  const files = Object.keys(entries)
    .sort()
    .map((k) => ({ name: `${name} › ${baseName(k)}`, bytes: entries[k] }))
    .filter((f) => isFit(f.bytes))
  const problems: PickResult['problems'] = []
  if (tooLarge) problems.push({ name, problem: 'too-large' })
  if (!files.length && !tooLarge) problems.push({ name, problem: 'no-fit-in-zip' })
  return { files, problems }
}
