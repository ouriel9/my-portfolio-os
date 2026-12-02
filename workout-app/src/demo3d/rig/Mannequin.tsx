/**
 * R3F wrapper around `MannequinView`. The pose is pushed imperatively by the
 * scene each frame (`ref.current.setPose(solved)`) — no React re-renders.
 */
import { forwardRef, useEffect, useImperativeHandle, useMemo } from 'react'
import { useFrame, useThree } from '@react-three/fiber'
import { MannequinView, type MuscleHighlight, DEFAULT_ACCENT, DEFAULT_BODY_COLOR } from './mannequin-view'
import type { SolvedPose } from './pose'

export interface MannequinProps {
  bodyColor?: string
  accent?: string
  highlight?: MuscleHighlight
  /** Optional static pose (for previews); animated scenes call `ref.setPose` instead. */
  pose?: SolvedPose
}

export const Mannequin = forwardRef<MannequinView, MannequinProps>(function Mannequin(
  { bodyColor = DEFAULT_BODY_COLOR, accent = DEFAULT_ACCENT, highlight, pose },
  ref,
) {
  const view = useMemo(() => new MannequinView({ bodyColor, accent }), []) // eslint-disable-line react-hooks/exhaustive-deps
  const invalidate = useThree((s) => s.invalidate)
  useImperativeHandle(ref, () => view, [view])
  useEffect(() => () => view.dispose(), [view])
  useEffect(() => {
    view.setColors(bodyColor, accent)
    invalidate()
  }, [view, bodyColor, accent, invalidate])
  const hKey = highlight ? `${highlight.primary.join(',')}|${highlight.secondary.join(',')}` : ''
  const first = useMemo(() => ({ done: false }), [])
  useEffect(() => {
    view.setHighlight(highlight, !first.done)
    first.done = true
    invalidate()
  }, [view, hKey, invalidate]) // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => {
    if (pose) {
      view.setPose(pose)
      invalidate()
    }
  }, [view, pose, invalidate])
  useFrame((_, dt) => {
    if (view.tick(dt)) invalidate()
  })
  return <primitive object={view.object3d} dispose={null} />
})
