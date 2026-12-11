// @vitest-environment jsdom
/**
 * The exercise viewer frames the worked muscles in Muscles and Work map modes (a fibre or a level must
 * read on a 360 px phone) and keeps the clip's framing in clay mode, and where the body would hide
 * the worked muscles from the close camera.
 */
import { act } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { clipWorkMap } from '@/data/anatomy'
import type { Bounds } from '@/demo3d/props/types'
import type { MuscleId } from '@/core/types'
import Viewer3D from './Viewer3D'

type Seen = { focus?: Bounds | null; view?: { azimuthDeg: number; elevationDeg: number } }
const seen: Seen[] = []
vi.mock('@/demo3d/DemoCanvas', () => ({
  DemoCanvas: (props: Seen) => {
    seen.push(props)
    return null
  },
}))

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
let root: ReturnType<typeof createRoot> | null = null
afterEach(() => {
  act(() => root?.unmount())
  root = null
  seen.length = 0
})

function propsFor(anatomy: 'clay' | 'muscles' | 'work', preset: 'three-quarter' | 'front' | 'back', clipId = 'barbell-bench-press', primary: MuscleId[] = ['chest']): Seen {
  const el = document.createElement('div')
  root = createRoot(el)
  act(() =>
    root!.render(
      <Viewer3D
        clipId={clipId}
        primary={primary}
        secondary={[]}
        playing={false}
        speed={1}
        preset={preset}
        anatomy={anatomy}
        workMap={clipWorkMap(clipId)}
        onStatus={() => {}}
        onReady={() => {}}
      />,
    ),
  )
  const last = seen[seen.length - 1]
  act(() => root?.unmount())
  root = null
  return last
}
const focusFor = (anatomy: 'clay' | 'muscles' | 'work', preset: 'three-quarter' | 'front' | 'back') => propsFor(anatomy, preset).focus

describe('Viewer3D framing', () => {
  it('frames the worked muscles in Muscles and Work map, the clip in clay', () => {
    expect(focusFor('clay', 'three-quarter')).toBeNull()
    const work = focusFor('work', 'three-quarter')
    expect(work).not.toBeNull()
    expect(focusFor('muscles', 'back')).not.toBeNull()
    // a lying figure seen from its feet: the clip's framing
    expect(focusFor('work', 'front')).toBeNull()
  })

  it('turns the 45° view to the back for a deadlift in Muscles and Work map, not in clay or for a bench press', () => {
    const dl = (anatomy: 'clay' | 'muscles' | 'work', preset: 'three-quarter' | 'back' = 'three-quarter') => propsFor(anatomy, preset, 'conventional-deadlift', ['glutes'])
    expect(dl('work').view).toEqual({ azimuthDeg: 125, elevationDeg: 10 })
    expect(dl('work').focus).not.toBeNull()
    expect(dl('muscles').view).toEqual({ azimuthDeg: 125, elevationDeg: 10 })
    expect(dl('clay').view).toBeUndefined()
    // another preset is what it says
    expect(dl('work', 'back').view).toBeUndefined()
    expect(propsFor('work', 'three-quarter').view).toBeUndefined()
  })
})
