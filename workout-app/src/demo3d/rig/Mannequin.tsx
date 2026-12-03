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
  /** Secondary-muscle colour (default: soft mix of body and accent). */
  secondaryAccent?: string
  highlight?: MuscleHighlight
  /** false = never request frames (off-screen viewer). Default true. */
  active?: boolean
  /** Optional static pose (for previews); animated scenes call `ref.setPose` instead. */
  pose?: SolvedPose
}

export const Mannequin = forwardRef<MannequinView, MannequinProps>(function Mannequin(
  { bodyColor = DEFAULT_BODY_COLOR, accent = DEFAULT_ACCENT, secondaryAccent, highlight, pose, active = true },
  ref,
) {
  const view = useMemo(() => new MannequinView({ bodyColor, accent }), [])
  const invalidate = useThree((s) => s.invalidate)
  useImperativeHandle(ref, () => view, [view])
  useEffect(() => () => view.dispose(), [view])
  useEffect(() => {
    view.setColors(bodyColor, accent, secondaryAccent)
    invalidate()
  }, [view, bodyColor, accent, secondaryAccent, invalidate])
  const hKey = highlight ? `${highlight.primary.join(',')}|${highlight.secondary.join(',')}` : ''
  const first = useMemo(() => ({ done: false }), [])
  useEffect(() => {
    view.setHighlight(highlight, !first.done)
    first.done = true
    invalidate()
  }, [view, hKey, invalidate])
  useEffect(() => {
    if (pose) {
      view.setPose(pose)
      invalidate()
    }
  }, [view, pose, invalidate])
  useFrame((_, dt) => {
    if (view.tick(dt) && active) invalidate()
  })
  return <primitive object={view.object3d} dispose={null} />
})
