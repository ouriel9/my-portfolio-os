/**
 * Motion tokens + provider (Fluid Functionalism tiers, design-principles M1).
 *
 *   import { MotionProvider, spring, exit, m, AnimatePresence } from '@/ui/motion'
 *   <m.div layoutId="pill" transition={spring.moderate} />
 *   <AnimatePresence initial={false}>{open && <m.div exit={{ opacity: 0, transition: exit.moderate }} />}</AnimatePresence>
 *
 * Rules
 *  - Use `m.*` (LazyMotion) components, never `motion.*` (it would pull the full bundle).
 *  - Never hand-write a duration: pick a tier. The bigger the thing that moves, the slower the tier.
 *    fast (80 ms): press, focus, toggles · moderate (160 ms): pills, sheets · slow (240 ms, bounce .12): timer, PR.
 *  - Exits are tweens one tier quicker (60 / 120 / 160 ms).
 *  - Transform + opacity only. `initial={false}` on AnimatePresence in lists. No stagger on routine lists.
 *  - Reduced motion is handled globally (`reducedMotion="user"`): transforms are dropped, fades stay.
 */
import { createElement, type ReactNode } from 'react'
import { LazyMotion, MotionConfig, type Transition } from 'motion/react'

export * as m from 'motion/react-m'
export { AnimatePresence, LayoutGroup, useReducedMotion, useAnimate, useMotionValue, animate } from 'motion/react'

export const spring = {
  fast: { type: 'spring', visualDuration: 0.08, bounce: 0 },
  moderate: { type: 'spring', visualDuration: 0.16, bounce: 0 },
  slow: { type: 'spring', visualDuration: 0.24, bounce: 0.12 },
} as const satisfies Record<string, Transition>

export const exit = {
  fast: { type: 'tween', duration: 0.06, ease: 'easeIn' },
  moderate: { type: 'tween', duration: 0.12, ease: 'easeIn' },
  slow: { type: 'tween', duration: 0.16, ease: 'easeIn' },
} as const satisfies Record<string, Transition>

/**
 * Icon swap in one fixed cell (M6): opacity + 4px blur + scale 0.6.
 *   <AnimatePresence initial={false} mode="popLayout">
 *     <m.span key={playing ? 'pause' : 'play'} {...iconSwap}>…</m.span>
 *   </AnimatePresence>
 */
export const iconSwap = {
  initial: { opacity: 0, scale: 0.6, filter: 'blur(4px)' },
  animate: { opacity: 1, scale: 1, filter: 'blur(0px)', transition: { type: 'tween', duration: 0.08, ease: 'easeOut' } },
  exit: { opacity: 0, scale: 0.6, filter: 'blur(4px)', transition: { type: 'tween', duration: 0.06, ease: 'easeIn' } },
} as const

const loadFeatures = () => import('./motion-features').then((mod) => mod.default)

/** Root provider: LazyMotion (domMax, async) + MotionConfig(reducedMotion="user", moderate spring default). */
export function MotionProvider({ children }: { children: ReactNode }) {
  return createElement(
    LazyMotion,
    { features: loadFeatures },
    createElement(MotionConfig, { reducedMotion: 'user', transition: spring.moderate }, children),
  )
}
