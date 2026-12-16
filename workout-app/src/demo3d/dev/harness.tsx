/**
 * Dev harness for the 3D engine (not part of the production bundle).
 *
 *   /dev-demo.html?list                      → all clip ids
 *   /dev-demo.html?clip=<id>                 → live viewer (orbit, playing)
 *   /dev-demo.html?clip=<id>&t=0.5&az=30&el=15  → frozen frame at a fixed view
 *   /dev-demo.html?sheet=<id>                → contact sheet: t ∈ {0, .25, .5, .75} × front / side / back / 45° views
 *                                              (relative to the figure, as the presets: clip.camera.facingDeg / sideView);
 *                                              ts=0,end,0.8 and views=front,side,back,top,3/4,hero,<az>[:<el>] pick others
 *   /dev-demo.html?stills[=<id>|content]     → pose-still gallery (dev/stills.tsx: reference set, one exercise's
 *                                              cue diagrams, or all of them; theme=, lang=, size=, cols=)
 *
 * Extra params: w, h (canvas px), bg (CSS colour or 'transparent'), hl=0 (no
 * muscle highlight), preset=<front|side|back|top|three-quarter>, speed.
 * Anatomy (dev/anatomy.tsx): anatomy=<clay|muscles|work>, debug=<uv|regions|fibre|slots>, loa=1, panel=0 (hide the readout),
 *   focus=1 (frame the worked muscles as the exercise viewer does in Muscles / Work map; hl= gives the primaries)
 * (lines of action + length readout), splits=1 (show reasoning splits); also on `sheet`.
 * Sets `window.__demoReady = true` once everything has rendered, the anatomy bake included (it lands from a worker).
 */
import { StrictMode, Suspense, lazy, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { addAfterEffect, useThree } from '@react-three/fiber'
import { DemoCanvas } from '../DemoCanvas'
import { getClip, listClipIds, registerClip } from '../clips/registry'
import { DEV_CLIPS } from './gallery'
import { formatReport, validateClip } from '../rig/validate'
import type { EvaluatedFrame } from '../clips/evaluate'
import { presetAngles, type CameraPreset } from '../scene/fit'
import type { MuscleId } from '@/core/types'
import { clipWorkMap } from '@/data/anatomy'
import type { AnatomyDebug, AnatomyMode } from '../rig/mannequin-view'
import type { SolvedPose } from '../rig/pose'
import type { AnatomyHit } from '../anatomy/hit'
import { AnatomyLines, AnatomyPanel } from './anatomy'
import { anatomyReady } from '../rig/anatomyBake'
import { framingFor, workedDefs } from '../anatomy/focus'

declare global {
  interface Window {
    __demoReady?: boolean
    __demoReport?: string
  }
}

// dev fit-check clips are only registered inside the harness
for (const c of DEV_CLIPS) if (!getClip(c.id)) registerClip(c)
// a deliberately broken clip to exercise fault isolation (never validated / shipped)
if (!getClip('dev-broken-clip')) {
  const idle = getClip('idle-stand')!
  registerClip({
    ...idle,
    id: 'dev-broken-clip',
    title: 'DEV · throws after t = 0.4',
    muscles: { primary: ['chest', 'quads'], secondary: ['triceps'] },
    frame(t: number) {
      if (t > 0.4) throw new Error('intentional failure for the fault-isolation check')
      return idle.frame(t)
    },
  })
}

declare global {
  interface Window {
    __demoEvents?: { orbitStarts: number; orbitEnds: number; viewChanges: number; clipErrors: string[]; lastView?: unknown }
  }
}
const events = (window.__demoEvents = { orbitStarts: 0, orbitEnds: 0, viewChanges: 0, clipErrors: [] as string[] })

const q = new URLSearchParams(location.search)
const num = (k: string) => (q.has(k) ? Number(q.get(k)) : undefined)
/** hl=0 → none; hl=chest,triceps|front-delts → primary|secondary; absent → the clip's own muscles */
function highlightParam() {
  const h = q.get('hl')
  if (h === null) return undefined
  if (h === '0') return { primary: [], secondary: [] }
  const [p = '', s = ''] = h.split('|')
  const list = (x: string) => x.split(',').filter(Boolean) as MuscleId[]
  return { primary: list(p), secondary: list(s) }
}

const anatomyMode = (q.get('anatomy') as AnatomyMode | null) ?? undefined
const anatomyDebug = (q.get('debug') as AnatomyDebug | null) ?? undefined
const anatomyDev = !!anatomyMode || !!anatomyDebug || q.get('loa') === '1'

const showSplits = q.get('splits') === '1'

function List() {
  useEffect(() => {
    window.__demoReady = true
  }, [])
  return (
    <div style={{ padding: 24 }}>
      <h1 style={{ font: '600 18px system-ui', margin: '0 0 12px' }}>Spotter 3D clips</h1>
      <ul id="clip-list">
        {listClipIds().map((id) => (
          <li key={id} data-clip={id}>
            {id} — <a href={`?clip=${id}`}>view</a> · <a href={`?sheet=${id}`}>sheet</a>
          </li>
        ))}
      </ul>
    </div>
  )
}

function Diagnostics({ clipId }: { clipId: string }) {
  const text = useMemo(() => {
    const c = getClip(clipId)
    return c ? formatReport(validateClip(c)) : `unknown clip ${clipId}`
  }, [clipId])
  useEffect(() => {
    window.__demoReport = text
  }, [text])
  return (
    <pre
      id="diagnostics"
      style={{
        position: 'absolute',
        left: 8,
        bottom: 8,
        margin: 0,
        maxWidth: '96vw',
        whiteSpace: 'pre-wrap',
        font: '11px ui-monospace, monospace',
        color: text.includes('OK') ? '#2d6a3e' : '#a3361b',
        background: 'rgba(255,255,255,0.75)',
        padding: '4px 6px',
        borderRadius: 4,
      }}
    >
      {text}
    </pre>
  )
}

/** Exposes render stats for scripts: window.__demoInfo = { frames, calls, triangles }. */
function InfoProbe() {
  const gl = useThree((s) => s.gl)
  useEffect(
    () =>
      addAfterEffect(() => {
        const w = window as unknown as { __demoInfo?: { frames: number; calls: number; triangles: number } }
        const i = w.__demoInfo ?? { frames: 0, calls: 0, triangles: 0 }
        i.frames++
        i.calls = gl.info.render.calls
        i.triangles = gl.info.render.triangles
        w.__demoInfo = i
      }),
    [gl],
  )
  return null
}

function Single({ clipId }: { clipId: string }) {
  const t = num('t')
  const az = num('az')
  const el = num('el')
  const w = num('w')
  const h = num('h')
  const bg = q.get('bg') ?? '#ece8e3'
  const preset = (q.get('preset') as CameraPreset | null) ?? 'three-quarter'
  const [playing, setPlaying] = useState(q.get('play') !== '0')
  const [active, setActive] = useState(q.get('active') !== '0')
  const [resetKey, setResetKey] = useState(0)
  const live = useRef<HTMLPreElement>(null)
  const pose = useRef<SolvedPose | null>(null)
  const [tap, setTap] = useState<AnatomyHit | null>(null)
  const workMap = useMemo(() => clipWorkMap(clipId), [clipId])
  const focus = useMemo(() => {
    const clip = getClip(clipId)
    if (q.get('focus') !== '1' || !clip || !anatomyMode || anatomyMode === 'clay') return null
    const angles = az !== undefined ? { azimuthDeg: az, elevationDeg: el ?? 10 } : presetAngles(preset, clip.camera)
    return framingFor(clip, workedDefs(anatomyMode === 'work' ? workMap : null, highlightParam()?.primary ?? []), angles)
  }, [clipId, workMap, az, el, preset])
  const onEvaluate = useCallback((e: EvaluatedFrame) => {
    pose.current = e.solved
    if (!live.current) return
    const d = e.solved.diagnostics
    const a = e.solved.angles
    live.current.textContent =
      `t=${e.t.toFixed(3)} effort=${e.frame.effort.toFixed(2)}  elbow L/R ${a.lElbow.toFixed(0)}/${a.rElbow.toFixed(0)}  knee ${a.lKnee.toFixed(0)}/${a.rKnee.toFixed(0)}  ` +
      `twist ${a.lForearmTwist.toFixed(0)}/${a.rForearmTwist.toFixed(0)}  reach(cm) ${Object.values(d.reachErrors)
        .map((v) => (v * 100).toFixed(1))
        .join('/')}` +
      (d.clamped.length ? `  CLAMP ${d.clamped.join(',')}` : '') +
      (d.warnings.length ? `  WARN ${d.warnings.join('; ')}` : '')
  }, [])
  useEffect(() => {
    const k = (ev: KeyboardEvent) => {
      if (ev.code === 'Space') setPlaying((p) => !p)
      if (ev.code === 'KeyA') setActive((a) => !a) // toggle `active`
      if (ev.code === 'KeyR') setResetKey((n) => n + 1) // re-frame to the preset
    }
    addEventListener('keydown', k)
    return () => removeEventListener('keydown', k)
  }, [])
  return (
    <div style={{ position: 'relative', width: w ?? '100vw', height: h ?? '100vh' }}>
      <DemoCanvas
        clipId={clipId}
        playing={playing}
        speed={num('speed') ?? 1}
        t={t}
        cameraPreset={preset}
        focus={focus}
        view={az !== undefined ? { azimuthDeg: az, elevationDeg: el ?? 10 } : undefined}
        instantCamera={t !== undefined}
        cameraTarget={q.has('tx') ? [num('tx')!, num('ty')!, num('tz')!] : undefined}
        cameraDistance={num('d')}
        background={bg}
        highlight={highlightParam()}
        preserveDrawingBuffer
        onEvaluate={onEvaluate}
        onReady={() => void anatomyReady().then(() => requestAnimationFrame(() => requestAnimationFrame(() => (window.__demoReady = true))))}
        active={active}
        resetKey={resetKey}
        secondaryAccent={q.get('sec') ?? undefined}
        bodyColor={q.get('body') ?? undefined}
        accent={q.get('accent') ?? undefined}
        quality={(q.get('quality') as 'high' | 'low' | null) ?? 'auto'}
        onOrbitStart={() => events.orbitStarts++}
        onOrbitEnd={() => events.orbitEnds++}
        onViewChange={(v) => {
          events.viewChanges++
          ;(events as { lastView?: unknown }).lastView = v
        }}
        onClipError={(err, id) => events.clipErrors.push(`${id}: ${(err as Error).message}`)}
        anatomy={anatomyMode}
        anatomyDebug={anatomyDebug}
        workMap={workMap}
        showReasoningSplits={showSplits}
        onFigureTap={anatomyDev ? setTap : undefined}
      >
        <InfoProbe />
        {q.get('loa') === '1' && <AnatomyLines pose={pose} />}
      </DemoCanvas>
      {anatomyDev && q.get('panel') !== '0' && <AnatomyPanel pose={pose} tap={tap} />}
      <pre
        ref={live}
        style={{ position: 'absolute', left: 8, top: 6, margin: 0, font: '11px ui-monospace, monospace', color: '#444' }}
      />
      {q.get('diag') !== '0' && <Diagnostics clipId={clipId} />}
    </div>
  )
}

/* ───────────── contact sheet ───────────── */

/**
 * Sheet times: `ts=0,mid1,end,mid2,0.8` (`end` = the turnaround, phases[1]; `mid1` / `mid2` = the middle of the
 * first / second moving segment); default 0, .25, .5, .75.
 * Sheet views: `views=front,side,back,top,3/4,hero` or azimuths (`views=0,90,200:35` = az[:el]); `el=` sets the
 * default elevation (10).
 */
function sheetTimes(clipId: string): number[] {
  const raw = q.get('ts')
  if (!raw) return [0, 0.25, 0.5, 0.75]
  // symbolic times: end = the turnaround; mid1 / mid2 = the middle of the first / second moving segment
  const ph = getClip(clipId)?.phases ?? []
  const segs = ph.map((p, i) => ({ ...p, to: ph[i + 1]?.at ?? 1 }))
  const moving = segs.filter((s) => s.kind !== 'pause')
  const mid = (i: number) => (moving[i] ? (moving[i].at + moving[i].to) / 2 : 0.5)
  const named: Record<string, number> = { end: ph[1]?.at ?? 0.5, mid1: mid(0), mid2: mid(1) }
  return raw.split(',').map((x) => named[x] ?? Number(x))
}
/** The front / side / back presets of the clip (they turn with `camera.facingDeg`) + 45° off its front. */
function sheetViews(clipId: string) {
  const cam = getClip(clipId)?.camera ?? { azimuthDeg: 45, elevationDeg: 10 }
  const az = (p: CameraPreset) => presetAngles(p, cam)!.azimuthDeg
  const el0 = num('el') ?? 10
  const named: Record<string, { az: number; el: number }> = {
    front: { az: az('front'), el: el0 },
    side: { az: az('side'), el: el0 },
    back: { az: az('back'), el: el0 },
    '3/4': { az: (az('front') + 45) % 360, el: el0 },
    top: { az: az('front'), el: 80 },
    hero: { az: cam.azimuthDeg, el: cam.elevationDeg },
  }
  const raw = q.get('views')
  if (!raw) return ['front', 'side', 'back', '3/4'].map((k) => ({ ...named[k], label: k }))
  return raw.split(',').map((v) => {
    if (named[v]) return { ...named[v], label: v }
    const [a, e] = v.split(':').map(Number)
    return { az: a, el: Number.isFinite(e) ? e : el0, label: `${a}°` }
  })
}

function Grabber({ want, onShot }: { want: string; onShot: (key: string, url: string) => void }) {
  const gl = useThree((s) => s.gl)
  const get = useThree((s) => s.get)
  const invalidate = useThree((s) => s.invalidate)
  const state = useRef({ key: '', frames: 0 })
  useEffect(() => {
    state.current = { key: want, frames: 0 }
    invalidate()
  }, [want, invalidate])
  useEffect(
    () =>
      addAfterEffect(() => {
        const s = state.current
        if (!s.key) return
        s.frames++
        // ≥ 4 frames, and until the scene stops asking for more (occluder decision, fades)
        if (s.frames < 4 || (get().internal.frames > 0 && s.frames < 90)) {
          // not invalidate() directly: from an after-effect, a frame requested while
          // the loop is about to stop would be dropped → request it on the next tick
          requestAnimationFrame(() => invalidate())
          return
        }
        const key = s.key
        s.key = ''
        onShot(key, gl.domElement.toDataURL('image/png'))
      }),
    [gl, get, invalidate, onShot],
  )
  return null
}

function Sheet({ clipId }: { clipId: string }) {
  const cell = num('cell') ?? 300
  const bg = q.get('bg') ?? '#ece8e3'
  const views = useMemo(() => sheetViews(clipId), [clipId])
  const sheetMap = useMemo(() => clipWorkMap(clipId), [clipId])
  const times = useMemo(() => sheetTimes(clipId), [clipId])
  const cells = useMemo(() => times.flatMap((t) => views.map((v) => ({ t, ...v, key: `${t}|${v.az}|${v.el}` }))), [times, views])
  const [idx, setIdx] = useState(0)
  const [shots, setShots] = useState<Record<string, string>>({})
  const [ready, setReady] = useState(false)
  const cur = cells[Math.min(idx, cells.length - 1)]
  const onShot = useCallback(
    (key: string, url: string) => {
      setShots((s) => ({ ...s, [key]: url }))
      setIdx((i) => i + 1)
    },
    [setShots],
  )
  const done = idx >= cells.length
  useEffect(() => {
    if (done) requestAnimationFrame(() => (window.__demoReady = true))
  }, [done])
  return (
    <div style={{ padding: 12 }}>
      <div style={{ font: '600 15px system-ui', marginBottom: 6 }}>
        {clipId} <span style={{ fontWeight: 400, color: '#666' }}>contact sheet</span>
      </div>
      <div style={{ display: 'grid', gridTemplateColumns: `repeat(${views.length}, ${cell}px)`, gap: 6 }} id="sheet">
        {cells.map((c) => (
          <figure key={c.key} style={{ margin: 0, position: 'relative', width: cell, height: cell, background: bg }}>
            {shots[c.key] && <img src={shots[c.key]} width={cell} height={cell} style={{ display: 'block' }} />}
            <figcaption
              style={{ position: 'absolute', left: 6, top: 4, font: '11px ui-monospace, monospace', color: '#555' }}
            >
              t={c.t.toFixed(2)} · {c.label} ({c.az}°{c.el !== 10 ? ` el ${c.el}` : ''})
            </figcaption>
          </figure>
        ))}
      </div>
      <div style={{ position: 'relative', marginTop: 8 }}>
        <Diagnostics clipId={clipId} />
      </div>
      {!done && (
        <div style={{ position: 'fixed', left: -10000, top: 0, width: cell, height: cell }}>
          <DemoCanvas
            clipId={clipId}
            playing={false}
            t={cur.t}
            view={{ azimuthDeg: cur.az, elevationDeg: cur.el }}
            instantCamera
            interactive={false}
            background={bg}
            onReady={() => void anatomyReady().then(() => requestAnimationFrame(() => setReady(true)))}
            highlight={highlightParam()}
            preserveDrawingBuffer
            anatomy={anatomyMode}
            anatomyDebug={anatomyDebug}
            workMap={sheetMap}
            showReasoningSplits={showSplits}
          >
            {ready && <Grabber want={cur.key} onShot={onShot} />}
          </DemoCanvas>
        </div>
      )}
    </div>
  )
}

// the stills gallery brings the app CSS with it: load it only in that mode
const StillsGallery = lazy(() => import('./stills'))

function App() {
  if (q.has('stills'))
    return (
      <Suspense fallback={null}>
        <StillsGallery which={q.get('stills') ?? ''} />
      </Suspense>
    )
  if (q.has('sheet')) return <Sheet clipId={q.get('sheet')!} />
  if (q.has('clip')) return <Single clipId={q.get('clip')!} />
  return <List />
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
