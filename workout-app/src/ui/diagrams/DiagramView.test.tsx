// @vitest-environment jsdom
import { createElement } from 'react'
import { createRoot } from 'react-dom/client'
import { act } from 'react-dom/test-utils'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { DiagramSpec } from '@/core/types'

const seen: Array<Record<string, unknown>> = []
vi.mock('./lazyStill', () => ({
  poseStill: () => (props: Record<string, unknown>) => {
    seen.push(props)
    return null
  },
}))
vi.mock('@/ui/chart/useElementWidth', () => ({ useElementWidth: () => [() => {}, 280] }))

import { DiagramView } from './DiagramView'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

let root: ReturnType<typeof createRoot> | null = null
afterEach(() => {
  act(() => root?.unmount())
  root = null
  seen.length = 0
})

function show(spec: DiagramSpec) {
  const host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  act(() => root!.render(createElement(DiagramView, { spec, exerciseId: 'barbell-bench-press' })))
}

describe('DiagramView pose', () => {
  it("W3-A18: a pose spec's mode reaches the still as its anatomy look", () => {
    show({ kind: 'pose', phase: 0.5, view: 'side', highlight: ['pectoralis-major'], mode: 'muscles' })
    expect(seen.at(-1)).toMatchObject({ exerciseId: 'barbell-bench-press', phase: 0.5, view: 'side', anatomy: 'muscles' })
  })

  it('no mode: the still gets none (clay by default)', () => {
    show({ kind: 'pose', phase: 0, view: 'front' })
    expect(seen.at(-1)?.anatomy).toBeUndefined()
  })
})
