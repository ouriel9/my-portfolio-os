/**
 * v3 (b, phase 2a): the FIT / ZIP route (V3-SPEC §7.6). The picked files are read into bytes, the
 * decoder and the inflate library load as their own chunk (only when a file is picked), every FIT
 * activity becomes candidates, and `applyCandidates` writes them with the same mapping, dedupe and
 * auto / review split as Health Connect.
 */
import type { ImportCandidate } from '@/core/importMap'
import { applyCandidates, type ApplyOptions, type ApplyResult } from './apply'

export interface FileProblem {
  name: string
  problem: string
}

export interface FileImportReport {
  /** Activities found in the files. */
  found: number
  result: ApplyResult
  problems: FileProblem[]
  /** Files that were cut short or had a wrong checksum (what was there was used). */
  partial: string[]
}

/** A picked file: the browser's File, or bytes (tests). */
export type PickedFile = File | PickedBytes

export interface PickedBytes {
  name: string
  bytes: Uint8Array
}

function isPickedBytes(f: PickedFile): f is PickedBytes {
  return ArrayBuffer.isView((f as PickedBytes).bytes)
}

async function bytesOf(f: PickedFile): Promise<Uint8Array> {
  return isPickedBytes(f) ? f.bytes : new Uint8Array(await f.arrayBuffer())
}

/** Candidates in the picked files (no writes). */
export async function candidatesInFiles(files: readonly PickedFile[]): Promise<{ candidates: ImportCandidate[]; problems: FileProblem[]; partial: string[] }> {
  const [{ fitFilesIn, MAX_PICK_BYTES }, { candidatesFromFit }] = await Promise.all([import('@/core/fit/zip'), import('@/core/fit/candidates')])
  const candidates: ImportCandidate[] = []
  const problems: FileProblem[] = []
  const partial: string[] = []
  const seen = new Set<string>()
  for (const f of files) {
    // Checked before reading: the bytes of the whole file would sit in memory at once.
    if (!isPickedBytes(f) && f.size > MAX_PICK_BYTES) {
      problems.push({ name: f.name, problem: 'too-large' })
      continue
    }
    let bytes: Uint8Array
    try {
      bytes = await bytesOf(f)
    } catch {
      problems.push({ name: f.name, problem: 'read-failed' })
      continue
    }
    const pick = fitFilesIn(f.name, bytes)
    problems.push(...pick.problems)
    for (const fit of pick.files) {
      const r = candidatesFromFit(fit.name, fit.bytes)
      if (r.problem) problems.push({ name: fit.name, problem: r.problem })
      if (r.partial) partial.push(fit.name)
      for (const c of r.candidates) {
        if (seen.has(c.key)) continue
        seen.add(c.key)
        candidates.push(c)
      }
    }
  }
  return { candidates, problems, partial }
}

/** Reads, decodes and writes the picked files. */
export async function importFiles(files: readonly PickedFile[], opts: ApplyOptions = {}): Promise<FileImportReport> {
  const { candidates, problems, partial } = await candidatesInFiles(files)
  const result = await applyCandidates(candidates, opts)
  return { found: candidates.length, result, problems, partial }
}
