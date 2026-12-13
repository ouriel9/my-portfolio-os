import { afterEach, describe, expect, it, vi } from 'vitest'
import { toast as sonnerToast } from 'sonner'
import { pushOverlay } from '@/app/overlays'
import { toast, toastPinned, toastUndo } from './Toaster'

const ids = () => sonnerToast.getToasts().map((t) => t.id)
const positionOf = (id: string | number) => {
  const t = sonnerToast.getToasts().find((x) => x.id === id)
  return t && 'position' in t ? t.position : undefined
}

afterEach(() => {
  vi.useRealTimers()
  for (const t of sonnerToast.getToasts()) sonnerToast.dismiss(t.id)
})

describe('toast placement', () => {
  it('plain notices go to the top, Undo to the bottom', () => {
    vi.useFakeTimers()
    const notice = toast('Saved')
    const undo = toastUndo('Set 1 deleted', () => {})
    vi.advanceTimersByTime(100)
    expect(positionOf(notice)).toBe('top-center')
    expect(positionOf(undo)).toBe('bottom-center')
  })

  it('Undo raised while a layer is open goes to the top', () => {
    vi.useFakeTimers()
    const close = pushOverlay(() => {})
    const undo = toastUndo('Set 1 deleted', () => {})
    vi.advanceTimersByTime(100)
    expect(positionOf(undo)).toBe('top-center')
    close()
  })

  it('a layer that closes in the same tap does not send Undo to the top', () => {
    vi.useFakeTimers()
    const close = pushOverlay(() => {})
    const undo = toastUndo('Set 1 deleted', () => {})
    close() // the sheet the delete came from closes right after
    vi.advanceTimersByTime(100)
    expect(positionOf(undo)).toBe('bottom-center')
  })
})

describe('toast.dismiss', () => {
  it('never closes the pinned update prompt', () => {
    vi.useFakeTimers()
    toastPinned('A new version is ready', { label: 'Reload', onClick: () => {} }, { id: 'forma-update' })
    const plain = toast('Saved')
    const undo = toastUndo('Set 1 deleted', () => {})
    vi.advanceTimersByTime(100)
    expect(ids()).toEqual(expect.arrayContaining(['forma-update', plain, undo]))
    toast.dismiss()
    expect(ids()).toEqual(['forma-update'])
    toast.dismiss('forma-update')
    expect(ids()).toEqual(['forma-update'])
  })

  it('cancels an action toast that has not appeared yet', () => {
    vi.useFakeTimers()
    const undo = toastUndo('Set 1 deleted', () => {})
    toast.dismiss(undo)
    vi.advanceTimersByTime(100)
    expect(ids()).not.toContain(undo)
  })
})
