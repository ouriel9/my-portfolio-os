/**
 * Dev gallery of pose stills (harness mode, loaded on demand so the app CSS only applies here).
 *
 *   /dev-demo.html?stills                 → one still per overlay type and view (the reference set)
 *   /dev-demo.html?stills=<exercise-id>   → every pose diagram in docs/research/cues/<id>.json
 *   /dev-demo.html?stills=content         → every pose diagram of every cue file
 *
 * Params: theme=dark|light (default dark), lang=en|he|fr (default en), size=<px> (default 240),
 * cols=<n> (grid columns, default: as many as fit), view=<preset> and from=/to= (index range)
 * to narrow the content set, anatomy=clay|muscles|work (the figure's look, default clay). Sets `window.__demoReady` once every still
 * has rendered (or fallen back).
 */
import '@/styles/index.css'
import { useEffect, useMemo, useState } from 'react'
import type { DiagramSpec, PoseOverlay, PoseView } from '@/core/types'
import { setLocale } from '@/i18n'
import { PoseStill } from '../still/PoseStill'

interface Case {
  id: string
  phase: number
  view: PoseView
  highlight?: string[]
  overlays?: PoseOverlay[]
  note: string
}

/** The reference set: each overlay type, each view, near and far rings, a depth marker, fallbacks. */
const REFERENCE: Case[] = [
  { id: 'cable-reverse-fly', phase: 0.36, view: 'front', highlight: ['lGrip', 'rGrip'], overlays: [{ type: 'level', at: 'shoulder' }, { type: 'level', at: 'pulley' }], note: 'T · shoulder + pulley levels · rings' },
  { id: 'cable-reverse-fly', phase: 0.0, view: 'front', highlight: ['lWrist', 'rWrist'], overlays: [{ type: 'arrow', joint: 'lGrip', dir: 'out' }, { type: 'arrow', joint: 'rGrip', dir: 'out' }], note: 'crossed · arrows out' },
  { id: 'cable-reverse-fly', phase: 0.36, view: 'side', highlight: ['lElbow', 'rElbow'], overlays: [{ type: 'angle', joint: 'lElbow' }], note: 'T side · elbow angle · far ring dashed' },
  { id: 'cable-reverse-fly', phase: 0.0, view: 'side', highlight: ['rear-delts'], overlays: [{ type: 'level', at: 'pulley' }], note: 'crossed side · muscle tint · pulley level' },
  { id: 'cable-reverse-fly', phase: 0.36, view: 'back', highlight: ['rear-delts'], overlays: [{ type: 'level', at: 'shoulder' }], note: 'back · T (content)' },
  { id: 'cable-reverse-fly', phase: 0.0, view: 'top', highlight: ['lWrist', 'rWrist'], note: 'top · crossed (content)' },
  { id: 'cable-reverse-fly', phase: 0.09, view: 'front', highlight: ['lGrip', 'rGrip'], note: 'front · cables crossed, hands apart (proposed for cross-the-cables)' },
  { id: 'seated-dumbbell-curl', phase: 0, view: 'side', highlight: ['lShoulder', 'lElbow', 'biceps'], overlays: [{ type: 'angle', joint: 'lShoulder' }], note: 'curl bottom · shoulder angle' },
  { id: 'seated-dumbbell-curl', phase: 0.29, view: 'side', highlight: ['biceps'], overlays: [{ type: 'angle', joint: 'lElbow' }, { type: 'angle', joint: 'lHip' }], note: 'curl top · elbow + hip angles' },
  { id: 'seated-hammer-curl', phase: 0.29, view: 'side', highlight: ['lWrist', 'lGrip'], overlays: [{ type: 'angle', joint: 'lWrist' }], note: 'hammer · wrist angle' },
  { id: 'seated-hammer-curl', phase: 0, view: 'three-quarter', highlight: ['brachialis', 'forearms'], overlays: [{ type: 'angle', joint: 'lKnee' }], note: 'hammer hero · knee angle' },
  { id: 'face-pull', phase: 0.0, view: 'side', highlight: ['pelvis', 'lumbar'], overlays: [{ type: 'level', at: 'pulley' }], note: 'face pull · pulley level (content)' },
  { id: 'barbell-back-squat', phase: 0.6, view: 'front', highlight: ['lKnee', 'rKnee'], overlays: [{ type: 'arrow', joint: 'lKnee', dir: 'out' }, { type: 'arrow', joint: 'rKnee', dir: 'out' }], note: 'squat · knees out (content)' },
  { id: 'barbell-back-squat', phase: 0.6, view: 'side', highlight: ['lHip', 'lKnee'], overlays: [{ type: 'level', at: 'hip' }, { type: 'angle', joint: 'lAnkle' }], note: 'squat depth · hip level · ankle' },
  { id: 'romanian-deadlift', phase: 0.31, view: 'side', highlight: ['pelvis'], overlays: [{ type: 'arrow', joint: 'pelvis', dir: 'back' }], note: 'RDL · hips back (content)' },
  { id: 'romanian-deadlift', phase: 0.31, view: 'front', highlight: ['pelvis'], overlays: [{ type: 'arrow', joint: 'pelvis', dir: 'back' }, { type: 'arrow', joint: 'chest', dir: 'forward' }], note: 'RDL front · depth markers (away / toward)' },
  { id: 'one-arm-dumbbell-row', phase: 0.31, view: 'back', highlight: ['lShoulder', 'rShoulder', 'lHip', 'rHip'], overlays: [{ type: 'level', at: 'shoulder' }, { type: 'level', at: 'hip' }], note: 'row · two levels (content)' },
  { id: 'barbell-bench-press', phase: 0.6, view: 'top', highlight: ['lElbow', 'rElbow'], overlays: [{ type: 'angle', joint: 'lShoulder' }], note: 'bench top · shoulder angle (content)' },
  { id: 'lat-pulldown', phase: 0.3, view: 'side', highlight: ['lElbow'], overlays: [{ type: 'arrow', joint: 'lElbow', dir: 'down' }, { type: 'arrow', joint: 'lShoulder', dir: 'back' }], note: 'pulldown · elbow down' },
  { id: 'my-custom-exercise', phase: 0.5, view: 'side', note: 'no clip → fallback' },
]

type CueFile = { id: string; cues?: Array<{ id: string; diagram?: DiagramSpec }> }
const CUE_FILES = import.meta.glob<CueFile>('../../../docs/research/cues/*.json', { eager: true, import: 'default' })

function contentCases(only?: string): Case[] {
  const out: Case[] = []
  for (const [path, file] of Object.entries(CUE_FILES)) {
    if (/\/_[^/]*$/.test(path) || !file?.cues) continue
    if (only && file.id !== only) continue
    const walk = (d: DiagramSpec | undefined, cue: string, tag = '') => {
      if (!d) return
      if (d.kind === 'pose') out.push({ id: file.id, phase: d.phase, view: d.view, highlight: d.highlight, overlays: d.overlays, note: `${cue}${tag}` })
      if (d.kind === 'compare') {
        walk(d.good, cue, ' (good)')
        walk(d.bad, cue, ' (bad)')
      }
    }
    for (const c of file.cues) walk(c.diagram, c.id)
  }
  return out
}

const describe = (c: Case) =>
  [
    `${c.id} · ${c.phase} · ${c.view}`,
    c.highlight?.length ? `hl ${c.highlight.join(', ')}` : '',
    ...(c.overlays ?? []).map((o) => (o.type === 'level' ? `level ${o.at}` : o.type === 'angle' ? `angle ${o.joint}` : `arrow ${o.joint} ${o.dir}`)),
  ].filter(Boolean)

export default function StillsGallery({ which }: { which: string }) {
  const q = new URLSearchParams(location.search)
  const theme = q.get('theme') === 'light' ? 'light' : 'dark'
  const lang = q.get('lang') === 'he' ? 'he' : q.get('lang') === 'fr' ? 'fr' : 'en'
  const size = Number(q.get('size') ?? 240) || 240
  const cols = Number(q.get('cols') ?? 0) || 0
  const onlyView = q.get('view')
  const from = Number(q.get('from') ?? 0) || 0
  const to = Number(q.get('to') ?? 0) || Infinity
  const anatomy = (['muscles', 'work'] as const).find((m) => m === q.get('anatomy'))
  const cases = useMemo(() => {
    const all = which === '' ? REFERENCE : which === 'content' ? contentCases() : contentCases(which)
    return all.filter((c) => !onlyView || c.view === onlyView).slice(from, to)
  }, [which, onlyView, from, to])
  const [done, setDone] = useState(0)

  useEffect(() => {
    document.documentElement.dataset.theme = theme
    document.documentElement.style.colorScheme = theme
    setLocale(lang)
    document.body.style.background = 'var(--color-raised)'
    document.body.style.color = 'var(--color-ink)'
  }, [theme, lang])

  useEffect(() => {
    const id = setInterval(() => {
      const n = document.querySelectorAll('[data-pose-still]:not([data-state="loading"])').length
      setDone(n)
      if (n >= cases.length) {
        clearInterval(id)
        window.__demoReady = true
      }
    }, 150)
    return () => clearInterval(id)
  }, [cases.length])

  return (
    <div className="p-4" style={{ ['--diagram-bg' as string]: 'var(--color-raised)' }}>
      <p className="mb-3 text-caption text-ink-2" id="stills-status">
        {which || 'reference'} · {theme} · {lang} · {done}/{cases.length}
      </p>
      <ul
        role="list"
        className="grid gap-x-3 gap-y-4"
        style={{ gridTemplateColumns: cols ? `repeat(${cols}, ${size}px)` : `repeat(auto-fill, minmax(${size}px, 1fr))` }}
      >
        {cases.map((c, i) => (
          <li key={`${c.id}-${c.note}-${i}`} className="flex min-w-0 flex-col gap-1">
            <PoseStill exerciseId={c.id} phase={c.phase} view={c.view} highlight={c.highlight} overlays={c.overlays} size={size} label={c.note} anatomy={anatomy} />
            <div dir="ltr" className="text-start text-ink-3" style={{ font: '10px/1.3 ui-monospace, monospace', maxWidth: size }}>
              <div className="text-ink-2">{c.note}</div>
              {describe(c).map((line) => (
                <div key={line}>{line}</div>
              ))}
            </div>
          </li>
        ))}
      </ul>
    </div>
  )
}
