/**
 * The anatomy bake off the main thread (V3-SPEC §8.6): `./anatomyBake.ts` posts the clay geometry's
 * layout, this runs `bakeAnatomy` and posts the typed arrays back, transferred, not copied.
 */
import { type BakeLayout, bakeAnatomy, bakeTransferables } from './body'

interface Scope {
  onmessage: ((e: MessageEvent<{ layout: BakeLayout }>) => void) | null
  postMessage(message: unknown, transfer?: Transferable[]): void
}
const scope = self as unknown as Scope

scope.onmessage = (e) => {
  try {
    const result = bakeAnatomy(e.data.layout)
    scope.postMessage({ ok: true, result }, bakeTransferables(result))
  } catch (err) {
    scope.postMessage({ ok: false, error: err instanceof Error ? err.message : String(err) })
  }
}
