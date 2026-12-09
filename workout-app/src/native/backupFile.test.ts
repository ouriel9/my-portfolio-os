/**
 * The JS side of the Android "save as" plugin, and its contract with the Java side
 * (BackupFilePlugin.java), which can't be built or run here: plugin and method names,
 * option and result keys, and the text kept out of the call options Capacitor persists.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest'
import javaSource from '../../android/app/src/main/java/app/forma/training/BackupFilePlugin.java?raw'

const core = vi.hoisted(() => ({ native: false, available: true, save: vi.fn() }))
vi.mock('@capacitor/core', () => ({
  Capacitor: {
    isNativePlatform: () => core.native,
    isPluginAvailable: (name: string) => core.available && name === 'BackupFile',
  },
  registerPlugin: (name: string) => (name === 'BackupFile' ? { save: core.save } : {}),
}))

import { canSaveNatively, saveFileNatively } from './backupFile'

beforeEach(() => {
  core.native = false
  core.available = true
  core.save.mockReset()
})

describe('canSaveNatively', () => {
  it('only in the app, and only when the plugin is in the APK', () => {
    expect(canSaveNatively()).toBe(false) // browser: the anchor download works there
    core.native = true
    expect(canSaveNatively()).toBe(true)
    core.available = false // an APK built before the plugin existed
    expect(canSaveNatively()).toBe(false)
  })
})

describe('saveFileNatively', () => {
  const opts = { fileName: 'spotter-backup-2026-12-03.json', mimeType: 'application/json', text: '{"a":1}' }

  it('passes the options through and reports the saved name', async () => {
    core.save.mockResolvedValue({ saved: true, name: 'my-backup.json' })
    await expect(saveFileNatively(opts)).resolves.toEqual({ saved: true, name: 'my-backup.json' })
    expect(core.save).toHaveBeenCalledWith(opts)
  })

  it('anything but saved: true is "not saved"; an empty name is no name', async () => {
    core.save.mockResolvedValue({})
    await expect(saveFileNatively(opts)).resolves.toEqual({ saved: false, name: undefined })
    core.save.mockResolvedValue({ saved: true, name: '' })
    await expect(saveFileNatively(opts)).resolves.toEqual({ saved: true, name: undefined })
  })

  it('a failed write rejects', async () => {
    core.save.mockRejectedValue(Object.assign(new Error('The file could not be written'), { code: 'WRITE_FAILED' }))
    await expect(saveFileNatively(opts)).rejects.toThrow('could not be written')
  })
})

describe('BackupFilePlugin.java contract', () => {
  it('has the name, method, options and result keys the JS side uses', () => {
    expect(javaSource).toMatch(/@CapacitorPlugin\(name = "BackupFile"\)/)
    expect(javaSource).toMatch(/@PluginMethod\s+public void save\(PluginCall call\)/)
    for (const key of ['fileName', 'mimeType', 'text']) expect(javaSource).toContain(`call.getString("${key}")`)
    expect(javaSource).toContain('r.put("saved", true)')
    expect(javaSource).toContain('r.put("saved", false)')
    expect(javaSource).toContain('r.put("name", name)')
  })

  it('keeps the text out of the call options persisted while the save screen is open', () => {
    // Capacitor writes those options into the activity's saved state (Binder, ~1 MB): with the
    // text in them, a backup of a few hundred KB crashed the app as the save screen opened.
    expect(javaSource).toContain('call.getData().remove("text")')
    expect(javaSource).not.toMatch(/call\.getString\("text",/)
  })
})
