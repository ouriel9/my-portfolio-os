/**
 * Settings access for UI code. The DB is the source of truth; locale/theme/units
 * are mirrored into localStorage so the first paint (before IndexedDB answers)
 * already has the right language, direction and colour scheme.
 */
import { useLiveQuery } from 'dexie-react-hooks'
import { db } from '@/core/db'
import { updateSettings, withSettingsDefaults } from '@/core/repo'
import type { Settings, ThemePref, Units } from '@/core/types'
import { getLocale, setLocale } from '@/i18n'

const MIRROR = 'forma.settings.mirror'

type Mirror = Pick<Settings, 'theme' | 'units'>

function readMirror(): Partial<Mirror> {
  try {
    return JSON.parse(localStorage.getItem(MIRROR) || '{}')
  } catch {
    return {}
  }
}

function writeMirror(s: Settings) {
  try {
    localStorage.setItem(MIRROR, JSON.stringify({ theme: s.theme, units: s.units } satisfies Mirror))
  } catch {
    /* ignore */
  }
}

// v3: one merge rule with getSettings (withSettingsDefaults), so distanceUnit follows the mirrored units.
const initial: Settings = withSettingsDefaults({ ...readMirror(), locale: getLocale() })

export function useSettings(): Settings {
  const s = useLiveQuery(() => db.settings.get('app'), [])
  return s ? withSettingsDefaults(s) : initial
}

export async function setSettings(patch: Partial<Omit<Settings, 'id'>>) {
  await updateSettings(patch)
  const s = withSettingsDefaults(await db.settings.get('app'))
  writeMirror(s)
  if (patch.locale) setLocale(patch.locale)
  if (patch.theme) applyTheme(patch.theme)
}

/* ── theme ── */

const media = typeof matchMedia !== 'undefined' ? matchMedia('(prefers-color-scheme: dark)') : null

export function resolveTheme(pref: ThemePref): 'dark' | 'light' {
  if (pref === 'system') return media?.matches === false ? 'light' : 'dark'
  return pref
}

export function applyTheme(pref: ThemePref = (readMirror().theme as ThemePref) ?? 'system') {
  const t = resolveTheme(pref)
  const root = document.documentElement
  root.dataset.theme = t
  root.style.colorScheme = t
  const meta = document.querySelector('meta[name="theme-color"]')
  // Hex mirrors of --color-bg (theme-color doesn't reliably accept oklch()).
  if (meta) meta.setAttribute('content', t === 'dark' ? '#100e0d' : '#f8f6f5')
}

media?.addEventListener('change', () => {
  if ((readMirror().theme ?? 'system') === 'system') applyTheme('system')
})

export function unitsLabel(u: Units, he: boolean) {
  return u === 'kg' ? (he ? 'ק״ג' : 'kg') : he ? 'ליב׳' : 'lb'
}
