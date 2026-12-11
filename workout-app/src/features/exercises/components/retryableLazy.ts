import { type ComponentType, type LazyExoticComponent, lazy } from 'react'

/**
 * `React.lazy` for a chunk that may fail to load (offline before it was
 * cached, or a deploy replaced it). A lazy component keeps a rejected import
 * for good — every later render rethrows the same error without importing
 * again — so a Retry that only remounts would fail forever. The returned getter
 * hands out one shared lazy component while it loads or once it has loaded,
 * and a fresh one (which imports again) after a failure: read it again on each
 * attempt.
 */
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- same constraint as React.lazy
export function retryableLazy<T extends ComponentType<any>>(load: () => Promise<{ default: T }>): () => LazyExoticComponent<T> {
  let current: LazyExoticComponent<T> | null = null
  return () => {
    if (!current) {
      const c: LazyExoticComponent<T> = lazy(() =>
        load().catch((err: unknown) => {
          if (current === c) current = null
          throw err
        }),
      )
      current = c
    }
    return current
  }
}
