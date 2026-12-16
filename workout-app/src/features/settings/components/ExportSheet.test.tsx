/**
 * The real <ExportSheet> against fake-indexeddb: the CSV it builds (custom exercise names)
 * and the save path (web download vs. the Android save screen, where "Saved" may only follow
 * a confirmed write).
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { db } from '@/core/db'
import * as repo from '@/core/repo'
import { setLocale } from '@/i18n'
import { canSaveNatively, saveFileNatively } from '@/native/backupFile'
import { toast, toastError } from '@/ui/Toaster'
import { settingsStrings } from '../strings'
import { ExportSheet, type ExportKind } from './ExportSheet'

vi.mock('@/native/backupFile', () => ({ canSaveNatively: vi.fn(() => false), saveFileNatively: vi.fn() }))
vi.mock('@/ui/Toaster', () => ({ toast: vi.fn(), toastError: vi.fn() }))

const t = settingsStrings.en
;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: Root | null = null
let host: HTMLElement | null = null

beforeAll(async () => {
  if (!window.matchMedia)
    window.matchMedia = ((query: string) => ({
      matches: false,
      media: query,
      onchange: null,
      addEventListener() {},
      removeEventListener() {},
      addListener() {},
      removeListener() {},
      dispatchEvent: () => false,
    })) as typeof window.matchMedia
  setLocale('en')
  await db.open()
  await repo.saveCustomExercise({
    id: 'custom-zz1',
    name: { he: 'לחיצת כתפיים שלי', en: 'My shoulder press', fr: 'My shoulder press' },
    equipment: 'machine',
    category: 'compound',
    group: 'shoulders',
    primary: ['front-delts'],
    secondary: [],
    logType: 'weight_reps',
    repRange: [8, 12],
    restSec: 90,
    incrementKg: 2.5,
    animation: null,
  })
  const s = await repo.startSession({
    title: 'A',
    workout: { id: 'w', name: 'A', exercises: [{ id: 'sl', exerciseId: 'custom-zz1', sets: 1, repMin: 8, repMax: 12, restSec: 90 }] },
  })
  const [x] = await repo.getSessionSets(s.id)
  await repo.toggleSetDone(x.id, { weightKg: 40, reps: 10 })
  await repo.finishSession(s.id)
})

beforeEach(() => {
  vi.mocked(canSaveNatively).mockReturnValue(false)
  vi.mocked(saveFileNatively).mockReset()
  vi.mocked(toast).mockClear()
  vi.mocked(toastError).mockClear()
})

afterEach(async () => {
  await act(async () => root?.unmount())
  host?.remove()
  root = host = null
})

/** Mounts the sheet and waits until the export is prepared (the Save button is enabled). */
async function open(kind: ExportKind) {
  const onClose = vi.fn()
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => root!.render(<ExportSheet kind={kind} onClose={onClose} />))
  await vi.waitFor(() => expect(button(t.saveFile).disabled).toBe(false), { timeout: 3000 })
  return onClose
}

function button(label: string): HTMLButtonElement {
  const b = [...document.querySelectorAll('button')].find((x) => x.textContent?.trim() === label)
  if (!b) throw new Error(`no button "${label}"`)
  return b
}

async function click(label: string) {
  await act(async () => {
    button(label).click()
    await new Promise((r) => setTimeout(r, 0))
  })
}

describe('ExportSheet CSV', () => {
  it('writes custom exercises by name, not by their id', async () => {
    // The CSV used to be built with a lookup captured on the first render, before the custom
    // exercises had loaded: the row said "custom-zz1".
    const writeText = vi.fn(async (_: string) => undefined)
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
    await open('csv')
    await click(t.copyText)
    expect(writeText).toHaveBeenCalledTimes(1)
    const [, row] = writeText.mock.calls[0][0].split('\n')
    expect(row.split(',')[3]).toBe('My shoulder press')
    expect(row).not.toContain('custom-zz1')
    expect(toast).toHaveBeenCalledWith(t.copiedCsv)
  })
})

describe('ExportSheet save', () => {
  it('web: downloads through an anchor and confirms', async () => {
    const createObjectURL = vi.fn(() => 'blob:x')
    const revokeObjectURL = vi.fn()
    Object.assign(URL, { createObjectURL, revokeObjectURL })
    const downloads: string[] = []
    const anchorClick = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      downloads.push(this.download)
    })
    const onClose = await open('backup')
    await click(t.saveFile)
    anchorClick.mockRestore()
    expect(createObjectURL).toHaveBeenCalledTimes(1)
    expect(downloads).toEqual([expect.stringMatching(/^spotter-backup-.*\.json$/)])
    expect(saveFileNatively).not.toHaveBeenCalled()
    expect(toast).toHaveBeenCalledWith(expect.stringMatching(/^Saved spotter-backup-.*\.json$/))
    expect(onClose).toHaveBeenCalled()
  })

  it('Android app: writes through the save screen and says "Saved" only after the write', async () => {
    vi.mocked(canSaveNatively).mockReturnValue(true)
    vi.mocked(saveFileNatively).mockResolvedValue({ saved: true, name: 'my-backup.json' })
    const onClose = await open('backup')
    expect(document.body.textContent).toContain(t.nativeHint)
    await click(t.saveFile)
    expect(saveFileNatively).toHaveBeenCalledTimes(1)
    const opts = vi.mocked(saveFileNatively).mock.calls[0][0]
    expect(opts.fileName).toMatch(/^spotter-backup-.*\.json$/)
    expect(opts.mimeType).toBe('application/json')
    expect(repo.checkBackup(JSON.parse(opts.text)).backup.data.sets.length).toBeGreaterThan(0)
    expect(toast).toHaveBeenCalledWith('Saved my-backup.json')
    expect(onClose).toHaveBeenCalled()
  })

  it('Android app: backing out of the save screen is not a success (and not an error)', async () => {
    vi.mocked(canSaveNatively).mockReturnValue(true)
    vi.mocked(saveFileNatively).mockResolvedValue({ saved: false })
    const onClose = await open('backup')
    await click(t.saveFile)
    expect(saveFileNatively).toHaveBeenCalledTimes(1)
    expect(toast).not.toHaveBeenCalled()
    expect(toastError).not.toHaveBeenCalled()
    expect(onClose).not.toHaveBeenCalled()
    expect(button(t.saveFile).disabled).toBe(false) // can try again
  })

  it('Android app: a failed write says so instead of "Saved"', async () => {
    vi.mocked(canSaveNatively).mockReturnValue(true)
    vi.mocked(saveFileNatively).mockRejectedValue(new Error('WRITE_FAILED'))
    const onClose = await open('backup')
    await click(t.saveFile)
    expect(toast).not.toHaveBeenCalled()
    expect(toastError).toHaveBeenCalledWith(t.saveFailed)
    expect(onClose).not.toHaveBeenCalled()
  })

  it('Android app: the CSV is saved as text/csv with its BOM', async () => {
    vi.mocked(canSaveNatively).mockReturnValue(true)
    vi.mocked(saveFileNatively).mockResolvedValue({ saved: true })
    await open('csv')
    await click(t.saveFile)
    const opts = vi.mocked(saveFileNatively).mock.calls[0][0]
    expect(opts.mimeType).toBe('text/csv')
    expect(opts.fileName).toMatch(/^spotter-sets-.*\.csv$/)
    expect(opts.text.startsWith('﻿date,time,workout,exercise')).toBe(true)
    expect(toast).toHaveBeenCalledWith(expect.stringMatching(/^Saved spotter-sets-.*\.csv$/))
  })
})
