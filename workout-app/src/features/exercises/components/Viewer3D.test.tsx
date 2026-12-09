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
import Viewer3D from './Viewer3D'

const seen: { focus?: Bounds | null }[] = []
vi.mock('@/demo3d/DemoCanvas', () => ({
  DemoCanvas: (props: { focus?: Bounds | null }) => {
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

function focusFor(anatomy: 'clay' | 'muscles' | 'work', preset: 'three-quarter' | 'front' | 'back') {
  const el = document.createElement('div')
  root = createRoot(el)
  act(() =>
    root!.render(
      <Viewer3D
        clipId="barbell-bench-press"
        primary={['chest']}
        secondary={[]}
        playing={false}
        speed={1}
        preset={preset}
        anatomy={anatomy}
        workMap={clipWorkMap('barbell-bench-press')}
        onStatus={() => {}}
        onReady={() => {}}
      />,
    ),
  )
  const last = seen[seen.length - 1]
  act(() => root?.unmount())
  root = null
  return last.focus
}

describe('Viewer3D framing', () => {
  it('frames the worked muscles in Muscles and Work map, the clip in clay', () => {
    expect(focusFor('clay', 'three-quarter')).toBeNull()
    const work = focusFor('work', 'three-quarter')
    expect(work).not.toBeNull()
    expect(focusFor('muscles', 'back')).not.toBeNull()
    // a lying figure seen from its feet: the clip's framing
    expect(focusFor('work', 'front')).toBeNull()
  })
})
