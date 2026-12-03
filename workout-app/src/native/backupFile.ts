/**
 * Bridge to the local Android plugin `BackupFile`
 * (android/app/src/main/java/app/forma/training/BackupFilePlugin.java).
 *
 * Android WebView drops `<a download>` clicks (the app registers no DownloadListener), so the
 * web save path (saveBlob) would report a file that was never written. In the app, exports are
 * saved through the system "save as" screen instead: the user picks where (Downloads, Drive…)
 * and the plugin writes the text there.
 *
 *   if (canSaveNatively()) {
 *     const r = await saveFileNatively({ fileName, mimeType: 'application/json', text })
 *     if (r.saved) toast(…)   // false: the user backed out, nothing was written
 *   }
 */
import { Capacitor, registerPlugin } from '@capacitor/core'

export interface SaveFileOptions {
  /** Suggested name; the user can change it in the save screen. */
  fileName: string
  /** Plain MIME type without parameters ("application/json", "text/csv"). */
  mimeType: string
  /** Written as UTF-8, exactly as given (a BOM stays a BOM). */
  text: string
}

export interface SaveFileResult {
  /** True once the whole text is written; false when the user backed out of the save screen. */
  saved: boolean
  /** The name the file was saved under, when the storage provider reports it. */
  name?: string
}

interface BackupFilePlugin {
  /** Rejects when the file could not be written (or no app can save files). */
  save(options: SaveFileOptions): Promise<SaveFileResult>
}

const BackupFile = registerPlugin<BackupFilePlugin>('BackupFile')

/** True in the Android app, where exports must be saved through the plugin. */
export function canSaveNatively(): boolean {
  try {
    return Capacitor.isNativePlatform() && Capacitor.isPluginAvailable('BackupFile')
  } catch {
    return false
  }
}

/** Opens the system save screen and writes `text` where the user chooses. */
export async function saveFileNatively(options: SaveFileOptions): Promise<SaveFileResult> {
  const r = await BackupFile.save(options)
  return { saved: r?.saved === true, name: r?.name || undefined }
}
