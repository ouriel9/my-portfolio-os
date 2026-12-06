/**
 * The lifter's own key/value notes for an exercise ("גובה פולי: 14", "מושב: 3"), live.
 * Shown on the exercise page, on the focus-mode exercise intro and in the focus details sheet.
 * Writes go through core/repo `setExerciseMemo` (mirrored into the legacy ExercisePrefs.setup).
 *
 *   const { items, loading, save } = useExerciseMemos('cable-reverse-fly')
 *   await save([{ key: 'גובה פולי', value: '14' }])
 *
 * Owner after v2 foundation: CUE-UI.
 */
import { useCallback, useMemo } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { setExerciseMemo } from '@/core/repo'
import type { ExerciseMemo, ExerciseMemoItem } from '@/core/types'

export interface ExerciseMemosApi {
  /** Current rows ([] while loading or when there is no memo). */
  items: ExerciseMemoItem[]
  /** The stored record (null = none, undefined = loading). */
  memo: ExerciseMemo | null | undefined
  loading: boolean
  /** Replace all rows (empty rows are dropped; [] deletes the memo). */
  save: (items: readonly ExerciseMemoItem[]) => Promise<void>
  /** Set one key's value (adds the row when missing; '' removes it). */
  setValue: (key: string, value: string) => Promise<void>
}

const EMPTY: ExerciseMemoItem[] = []

export function useExerciseMemos(exerciseId: string | null | undefined): ExerciseMemosApi {
  const memo = useLiveQuery(async () => (exerciseId ? ((await db.exerciseMemos.get(exerciseId)) ?? null) : null), [exerciseId])
  const items = memo?.items ?? EMPTY

  const save = useCallback(
    async (next: readonly ExerciseMemoItem[]) => {
      if (!exerciseId) return
      await setExerciseMemo(exerciseId, next)
    },
    [exerciseId],
  )

  const setValue = useCallback(
    async (key: string, value: string) => {
      if (!exerciseId) return
      const current = (await db.exerciseMemos.get(exerciseId))?.items ?? []
      const at = current.findIndex((i) => i.key === key)
      const next = !value.trim()
        ? current.filter((i) => i.key !== key)
        : at < 0
          ? [...current, { key, value }]
          : current.map((i, k) => (k === at ? { key, value } : i))
      await setExerciseMemo(exerciseId, next)
    },
    [exerciseId],
  )

  return useMemo(() => ({ items, memo, loading: memo === undefined, save, setValue }), [items, memo, save, setValue])
}
