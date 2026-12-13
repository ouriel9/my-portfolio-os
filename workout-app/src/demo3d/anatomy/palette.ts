/**
 * Colours of the anatomy modes (V3-SPEC §8.1 "Style"), shared by the shader and the DOM legend so
 * the swatches are exactly what the figure shows. Pure (no three.js): the page imports it.
 *
 * - Muscles: the illustrative "atlas" look, muscle red-brown with pale tendons and darker fibre lines.
 * - Work map: the anatomy desaturated, and a single-hue ramp to the accent in 4 steps. LIGHTNESS
 *   carries the order (base 0.88 → 0.78 → 0.66 → 0.53 in OKLab L), so the levels survive colour
 *   blindness; the hue and chroma come from the theme's muscle accent. No rainbow.
 */

export const MUSCLE_TONE = '#a4584a'
export const TENDON_TONE = '#e9dfd1'

type RGB = [number, number, number]

const toLin = (c: number) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4)
const toSrgb = (c: number) => (c <= 0.0031308 ? 12.92 * c : 1.055 * c ** (1 / 2.4) - 0.055)

/** Parse '#rrggbb' or 'rgb(r, g, b)' / 'rgb(r g b)' into 0 … 1 sRGB. */
export function parseRgb(css: string | undefined | null): RGB | null {
  if (!css) return null
  const s = css.trim()
  const hex = /^#([0-9a-f]{6})$/i.exec(s)
  if (hex) {
    const n = parseInt(hex[1], 16)
    return [((n >> 16) & 255) / 255, ((n >> 8) & 255) / 255, (n & 255) / 255]
  }
  const m = /^rgba?\(\s*([\d.]+)[\s,]+([\d.]+)[\s,]+([\d.]+)/i.exec(s)
  if (m) return [Number(m[1]) / 255, Number(m[2]) / 255, Number(m[3]) / 255]
  return null
}

function rgbToOklab([r, g, b]: RGB): RGB {
  const R = toLin(r)
  const G = toLin(g)
  const B = toLin(b)
  const l = Math.cbrt(0.4122214708 * R + 0.5363325363 * G + 0.0514459929 * B)
  const m = Math.cbrt(0.2119034982 * R + 0.6806995451 * G + 0.1073969566 * B)
  const s = Math.cbrt(0.0883024619 * R + 0.2817188376 * G + 0.6299787005 * B)
  return [
    0.2104542553 * l + 0.793617785 * m - 0.0040720468 * s,
    1.9779984951 * l - 2.428592205 * m + 0.4505937099 * s,
    0.0259040371 * l + 0.7827717662 * m - 0.808675766 * s,
  ]
}

function oklabToRgb([L, a, b]: RGB): RGB {
  const l = (L + 0.3963377774 * a + 0.2158037573 * b) ** 3
  const m = (L - 0.1055613458 * a - 0.0638541728 * b) ** 3
  const s = (L - 0.0894841775 * a - 1.291485548 * b) ** 3
  const R = 4.0767416621 * l - 3.3077115913 * m + 0.2309699292 * s
  const G = -1.2684380046 * l + 2.6097574011 * m - 0.3413193965 * s
  const B = -0.0041960863 * l - 0.7034186147 * m + 1.707614701 * s
  const c = (x: number) => Math.min(1, Math.max(0, toSrgb(x)))
  return [c(R), c(G), c(B)]
}

const hex = (c: RGB) => `#${c.map((x) => Math.round(x * 255).toString(16).padStart(2, '0')).join('')}`

/** OKLab lightness of a colour (0 … 1). */
export const lightnessOf = (css: string): number => {
  const c = parseRgb(css)
  return c ? rgbToOklab(c)[0] : NaN
}

/** OKLab lightness of the work-map steps: level 0 (base) … 3. Strictly decreasing. */
export const WORK_LIGHTNESS = [0.88, 0.78, 0.66, 0.53] as const
/** Chroma of each step, as a share of the accent's chroma. */
const WORK_CHROMA = [0.06, 0.45, 0.85, 1] as const

export interface WorkRamp {
  /** Level 0: the desaturated anatomy under the map. */
  base: string
  low: string
  moderate: string
  high: string
}

/** The 4-step work-map ramp toward the accent (any '#rrggbb' or 'rgb()' colour). */
export function workRamp(accent: string | undefined | null): WorkRamp {
  const lab = rgbToOklab(parseRgb(accent) ?? parseRgb('#FF6A2B')!)
  const chroma = Math.hypot(lab[1], lab[2]) || 1e-6
  const ha = lab[1] / chroma
  const hb = lab[2] / chroma
  const step = (i: 0 | 1 | 2 | 3) => {
    const c = Math.min(chroma, 0.19) * WORK_CHROMA[i]
    return hex(oklabToRgb([WORK_LIGHTNESS[i], ha * c, hb * c]))
  }
  return { base: step(0), low: step(1), moderate: step(2), high: step(3) }
}
