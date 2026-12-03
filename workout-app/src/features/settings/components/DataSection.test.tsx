/**
 * Settings › Data restore paths: a backup kept as text (Export › Copy as text) goes back in
 * through "Import from text" and the same confirm as a file; the file picker also takes .txt.
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { BACKUP_FORMAT, BACKUP_VERSION, type Backup } from '@/core/repo'
import { setLocale } from '@/i18n'
import { settingsStrings } from '../strings'
import { DataSection } from './DataSection'

vi.mock('@/ui/Toaster', () => ({ toast: vi.fn(), toastError: vi.fn(), toastUndo: vi.fn() }))

const t = settingsStrings.en
;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const backup: Backup = {
  format: BACKUP_FORMAT,
  version: BACKUP_VERSION,
  exportedAt: Date.UTC(2026, 11, 2, 9),
  data: {
    programs: [],
    sessions: [{ id: 's1', title: 'A', startedAt: 1, endedAt: 2, exercises: [] }],
    sets: [
      { id: 'x1', sessionId: 's1', sessionExerciseId: 'e1', exerciseId: 'barbell-bench-press', index: 0, kind: 'normal', weightKg: 80, reps: 8, done: true, completedAt: 2, createdAt: 1 },
      { id: 'x2', sessionId: 's1', sessionExerciseId: 'e1', exerciseId: 'barbell-bench-press', index: 1, kind: 'normal', weightKg: 80, reps: 8, done: true, completedAt: 3, createdAt: 1 },
    ],
    bodyweights: [],
    customExercises: [],
    settings: [],
    exercisePrefs: [],
  },
}

let root: Root | null = null
let host: HTMLElement | null = null

beforeAll(() => {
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
})

beforeEach(async () => {
  host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => root!.render(<DataSection />))
})

afterEach(async () => {
  await act(async () => root?.unmount())
  host?.remove()
  root = host = null
  Reflect.deleteProperty(navigator, 'clipboard')
})

const tick = () => new Promise((r) => setTimeout(r, 0))

/** The button labelled exactly `label`, else a list row that starts with it (label + description). */
function button(label: string): HTMLButtonElement {
  const all = [...document.querySelectorAll('button')]
  const b = all.find((x) => x.textContent?.trim() === label) ?? all.find((x) => x.textContent?.startsWith(label))
  if (!b) throw new Error(`no button "${label}"`)
  return b
}

async function click(label: string) {
  await act(async () => {
    button(label).click()
    await tick()
  })
}

const field = () => document.querySelector<HTMLTextAreaElement>('[data-testid="backup-text"]')

async function type(value: string) {
  const el = field()!
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value')!.set!.call(el, value)
    el.dispatchEvent(new Event('input', { bubbles: true }))
    await tick()
  })
}

const confirmShown = () => document.body.textContent?.includes(t.importTitle) ?? false

describe('Import from text', () => {
  it('a pasted backup goes to the same confirm as a file', async () => {
    await click(t.importText)
    await vi.waitFor(() => expect(field()).not.toBeNull())
    expect(button(t.importTextConfirm).disabled).toBe(true)
    await type(`\n  ${JSON.stringify(backup)}\n`)
    await click(t.importTextConfirm)
    await vi.waitFor(() => expect(confirmShown()).toBe(true))
    // The confirm summarises the pasted backup ("1 workout, 2 sets").
    expect(document.body.textContent).toContain('2 sets')
    expect(button(t.importConfirm)).toBeTruthy()
  })

  it('text that is not a backup is refused with a text-specific message, and nothing is asked', async () => {
    await click(t.importText)
    await vi.waitFor(() => expect(field()).not.toBeNull())
    await type(JSON.stringify(backup).slice(0, 200)) // a note app cut it short
    await click(t.importTextConfirm)
    expect(document.body.textContent).toContain(t.importTextErrors.format)
    expect(field()!.getAttribute('aria-invalid')).toBe('true')
    expect(confirmShown()).toBe(false)
  })

  it('"Paste from clipboard" reads the clipboard and checks it at once', async () => {
    Object.defineProperty(navigator, 'clipboard', { value: { readText: vi.fn(async () => JSON.stringify(backup)) }, configurable: true })
    await click(t.importText)
    await vi.waitFor(() => expect(field()).not.toBeNull())
    await click(t.pasteText)
    await vi.waitFor(() => expect(confirmShown()).toBe(true))
  })

  it('a refused clipboard read says how to paste by hand', async () => {
    Object.defineProperty(navigator, 'clipboard', {
      value: { readText: vi.fn(async () => Promise.reject(new DOMException('denied', 'NotAllowedError'))) },
      configurable: true,
    })
    await click(t.importText)
    await vi.waitFor(() => expect(field()).not.toBeNull())
    await click(t.pasteText)
    expect(document.body.textContent).toContain(t.importTextErrors.read)
    expect(confirmShown()).toBe(false)
  })
})

describe('Import backup file picker', () => {
  it('also accepts a backup kept as a .txt file', () => {
    const accept = document.querySelector<HTMLInputElement>('[data-testid="backup-file"]')!.accept.split(',')
    expect(accept).toEqual(expect.arrayContaining(['.json', 'application/json', '.txt', 'text/plain']))
  })
})
