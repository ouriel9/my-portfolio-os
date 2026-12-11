/**
 * CSS colour resolution for the viewer's colour props.
 *
 * three.js only parses hex / rgb() / hsl() / named colours. The app's design
 * tokens are oklch() custom properties, so any colour prop may also be:
 *   - `var(--token)` (optionally with a fallback: `var(--token, #fff)`), or
 *   - any CSS colour the browser understands (oklch(), lab(), color-mix(), …).
 * Those are converted to sRGB by painting one pixel on a 2D canvas, which is
 * exact for every syntax the browser supports. Results are cached.
 */
import { useEffect, useState } from 'react'

const cache = new Map<string, string>()
let ctx: CanvasRenderingContext2D | OffscreenCanvasRenderingContext2D | null | undefined

const SIMPLE = /^(#[0-9a-f]{3,8}|rgba?\([^)]*\)|hsla?\([^)]*\)|[a-z]+)$/i

function paintContext() {
  if (ctx !== undefined) return ctx
  try {
    if (typeof OffscreenCanvas !== 'undefined') ctx = new OffscreenCanvas(1, 1).getContext('2d', { willReadFrequently: true })
    else if (typeof document !== 'undefined') {
      const c = document.createElement('canvas')
      c.width = c.height = 1
      ctx = c.getContext('2d', { willReadFrequently: true })
    } else ctx = null
  } catch {
    ctx = null
  }
  return ctx
}

/** Convert any CSS colour string to `#rrggbb` (browser only; returns the input unchanged elsewhere). */
export function cssColorToHex(color: string): string {
  const key = color.trim()
  if (!key) return key
  const hit = cache.get(key)
  if (hit) return hit
  const c = paintContext()
  if (!c) return key
  c.clearRect(0, 0, 1, 1)
  c.fillStyle = '#000'
  c.fillStyle = key // invalid syntax leaves the previous fill
  c.fillRect(0, 0, 1, 1)
  const [r, g, b] = c.getImageData(0, 0, 1, 1).data
  const hex = `#${[r, g, b].map((v) => v.toString(16).padStart(2, '0')).join('')}`
  cache.set(key, hex)
  return hex
}

/** Resolve `var(--x[, fallback])` against an element (default: the document root). */
export function resolveCssVar(input: string, el?: Element | null): string {
  const m = /^var\(\s*(--[\w-]+)\s*(?:,\s*(.+))?\)$/.exec(input.trim())
  if (!m || typeof getComputedStyle === 'undefined' || typeof document === 'undefined') return input
  const v = getComputedStyle(el ?? document.documentElement).getPropertyValue(m[1]).trim()
  return v || (m[2] ? m[2].trim() : '')
}

/** Resolve a colour prop to something three.js can parse. `undefined` passes through. */
export function resolveColor(input: string | undefined, el?: Element | null): string | undefined {
  if (input === undefined) return undefined
  let v = input.trim()
  if (v.startsWith('var(')) v = resolveCssVar(v, el)
  if (!v) return undefined
  if (SIMPLE.test(v) && !/^(oklch|oklab|lab|lch|color)$/i.test(v)) return v
  return cssColorToHex(v)
}

/**
 * React hook: resolve a colour prop and re-resolve when the theme may have
 * changed (class / style / data-* attribute changes on <html> or <body>, or a
 * prefers-color-scheme flip) — needed for `var(--token)` inputs.
 */
export function useResolvedColor(input: string | undefined): string | undefined {
  const [, bump] = useState(0)
  const dynamic = !!input && input.trim().startsWith('var(')
  useEffect(() => {
    if (!dynamic || typeof document === 'undefined') return
    const update = () => bump((n) => n + 1)
    const mo = new MutationObserver(update)
    const opts = { attributes: true, attributeFilter: ['class', 'style', 'data-theme', 'data-mode'] }
    mo.observe(document.documentElement, opts)
    if (document.body) mo.observe(document.body, opts)
    const mq = typeof matchMedia !== 'undefined' ? matchMedia('(prefers-color-scheme: dark)') : null
    mq?.addEventListener('change', update)
    return () => {
      mo.disconnect()
      mq?.removeEventListener('change', update)
    }
  }, [dynamic])
  return resolveColor(input)
}
