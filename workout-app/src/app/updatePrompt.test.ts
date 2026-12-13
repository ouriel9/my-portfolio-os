import { describe, expect, it, vi } from 'vitest'
import { updateHandlers, type UpdatePromptKind } from './updatePrompt'

function setup() {
  const applyUpdate = vi.fn()
  const reload = vi.fn()
  const prompts: Array<{ kind: UpdatePromptKind; onReload: () => void }> = []
  const h = updateHandlers({ applyUpdate, reload, prompt: (kind, onReload) => prompts.push({ kind, onReload }) })
  return { h, applyUpdate, reload, prompts }
}

describe('updateHandlers', () => {
  it('offers the update without reloading or activating anything', () => {
    const { h, applyUpdate, reload, prompts } = setup()
    h.onNeedRefresh()
    expect(prompts.map((p) => p.kind)).toEqual(['available'])
    expect(applyUpdate).not.toHaveBeenCalled()
    expect(reload).not.toHaveBeenCalled()
  })

  it('reloads the tab where Reload was tapped once the new worker controls it', () => {
    const { h, applyUpdate, reload, prompts } = setup()
    h.onNeedRefresh()
    prompts[0].onReload()
    expect(applyUpdate).toHaveBeenCalledTimes(1)
    expect(reload).not.toHaveBeenCalled() // not before the new worker has taken over
    h.onNeedReload()
    expect(reload).toHaveBeenCalledTimes(1)
  })

  it('does not reload another open tab when the update was applied elsewhere', () => {
    // This tab saw the prompt too but the user tapped Reload in a different tab: the new worker
    // takes control here as well. Reloading would drop unsaved drafts in this tab.
    const { h, reload, prompts } = setup()
    h.onNeedRefresh()
    h.onNeedReload()
    expect(reload).not.toHaveBeenCalled()
    expect(prompts.map((p) => p.kind)).toEqual(['available', 'applied'])
    // The user reloads when it suits them.
    prompts[1].onReload()
    expect(reload).toHaveBeenCalledTimes(1)
  })
})
