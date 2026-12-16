/**
 * The 3D technique viewer frame: a reserved aspect-ratio box (no layout shift),
 * the lazily loaded engine inside it, and the controls around it — play/pause,
 * 0.5× / 1× speed, camera presets, orbit by dragging (engine), muscle legend.
 *
 * The canvas only animates while it is on screen and the document is visible.
 * A missing clip shows the mannequin in a neutral stance with the muscles lit
 * and a caption; a device without WebGL gets a static message. Text content
 * never waits for any of this.
 */
import { Component, Suspense, useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import type { ExerciseDef } from '@/core/types'
import { formatNumber } from '@/core/units'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { CubeIcon, InfoIcon, PauseIcon, PlayIcon } from '@/ui/icons'
import { AnimatePresence, iconSwap, m, useReducedMotion } from '@/ui/motion'
import { saveCustomExercise } from '@/core/repo'
import { LIBRARY } from '@/data/library'
import { toastError } from '@/ui/Toaster'
import { select } from '@/native/haptics'
import { useDocumentVisible, useInView, useMuscleColors } from '../hooks'
import { exStrings } from '../strings'
import { CLIP_IDS, hasClip } from '@/demo3d/clip-ids'
import { AdaptiveSegmentedControl } from './AdaptiveSegmentedControl'
import { ExercisePickerSheet } from './ExercisePickerSheet'
import { retryableLazy } from './retryableLazy'
import type { ViewerStatus } from './Viewer3D'
import { useSettings } from '@/app/settings'
import type { AnatomyHit } from '@/demo3d/anatomy/hit'
import { anatomyStrings } from '../anatomyStrings'
import { ANATOMY_MODES, useAnatomyMode, type ViewerMode } from '../anatomyMode'
import { type RegionTarget, exerciseAnatomy, targetForTap } from '../anatomyModel'
import { ExerciseMuscleList, RegionSheet, WorkMapLegend, rampFor } from './AnatomyPanels'

/** The engine chunk; after a failed load the next attempt imports it again. */
const viewer3D = retryableLazy(() => import('./Viewer3D'))

type Preset = 'front' | 'side' | 'back' | 'top' | 'three-quarter'
const PRESETS: Preset[] = ['front', 'side', 'back', 'top', 'three-quarter']

type Status = ViewerStatus | 'error'

/** "Moves like" can only point at built-ins (they carry the clips). */
let builtinIds: ReadonlySet<string> | null = null
const getBuiltinIds = () => (builtinIds ??= new Set(LIBRARY.map((e) => e.id)))

/**
 * Overlay controls sit on the 3D frame, so they must not grow with the text size
 * (at 200 % they would cover the mannequin): fixed 44 px, label capped at 18 px.
 */
const OVERLAY_SIZE = 'size-[44px] [&_svg]:size-[20px]'
const OVERLAY_PILL = 'h-[44px] min-w-[56px] px-3 text-[length:min(0.9375rem,18px)] font-semibold leading-none'

/** Known before the engine chunk loads (the clip-id manifest has no three.js). */
const initialStatus = (clipId: string | null): ViewerStatus =>
  hasClip(clipId) ? 'clip' : CLIP_IDS.length ? 'fallback' : 'none'

export interface TechniqueViewerProps {
  exercise: ExerciseDef
  compact?: boolean
  /** A square frame (the focus demo sheet): the figure gets the room a lying or reaching pose needs. */
  tall?: boolean
  /** Shown after the camera and mode controls, before the long muscle list (the focus demo sheet's cues). */
  below?: ReactNode
  /**
   * Open on this mode whatever mode the device remembers (the focus demo sheet and the details viewer pass
   * 'clay': the whole figure doing the movement). The saved mode is left alone, and a mode picked in this
   * viewer holds for this viewer only.
   */
  openMode?: ViewerMode
  /**
   * The "Muscles in this exercise" list under the Muscles and Work map views. Default true; false on
   * the exercise page, which shows that list in a section of its own (the Clay legend stays).
   */
  muscleList?: boolean
  className?: string
}

export function TechniqueViewer({ exercise, compact, tall, below, openMode, muscleList = true, className }: TechniqueViewerProps) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const ta = useStrings(anatomyStrings)
  const L = useL()
  const settings = useSettings()
  const [mode, setMode] = useAnatomyMode(openMode)
  const [region, setRegion] = useState<RegionTarget | null>(null)
  const reduced = useReducedMotion()
  const [frame, setFrame] = useState<HTMLDivElement | null>(null)
  const near = useInView(frame, '240px')
  const onScreen = useInView(frame)
  const docVisible = useDocumentVisible()
  const colors = useMuscleColors()

  const [mounted, setMounted] = useState(false)
  const [userPlaying, setUserPlaying] = useState(!reduced)
  const [speed, setSpeed] = useState<1 | 0.5>(1)
  const [preset, setPreset] = useState<Preset>('three-quarter')
  const [status, setStatus] = useState<Status>(() => initialStatus(exercise.animation))
  const [ready, setReady] = useState(false)
  const [touched, setTouched] = useState(false)
  // After a drag the view is "free": no preset is selected, and tapping any preset
  // (even the previous one) re-frames. `reframe` makes a repeated preset a new request.
  const [free, setFree] = useState(false)
  const [reframe, setReframe] = useState(0)
  const [attempt, setAttempt] = useState(0)
  // re-read per attempt: Retry after a failed chunk load gets a component that imports again
  const Viewer3D = useMemo(() => viewer3D(), [attempt])
  const [pickDemo, setPickDemo] = useState(false)
  const drag = useRef<{ x: number; y: number } | null>(null)
  // A custom exercise has no clip of its own; the fix is a "moves like" built-in, not waiting.
  const customNoDemo = !!exercise.custom && !hasClip(exercise.animation)

  const chooseDemo = async (id: string) => {
    try {
      await saveCustomExercise({ ...exercise, animation: id })
    } catch {
      toastError(t.saveFailed)
    }
  }

  // Mount the engine once the frame comes near the viewport; keep it mounted after.
  useEffect(() => {
    if (near) setMounted(true)
  }, [near])

  const onStatus = useCallback((s: ViewerStatus) => setStatus(s), [])
  const onReady = useCallback(() => setReady(true), [])
  const onError = useCallback(() => setStatus('error'), [])

  const showSplits = settings.showReasoningSplits
  const anatomy = useMemo(
    () => exerciseAnatomy(exercise, { showReasoningSplits: showSplits }),
    [exercise.id, exercise.custom, exercise.primary, exercise.secondary, showSplits],
  )
  const ramp = useMemo(() => rampFor(colors.primary), [colors.primary])
  const rowsRef = useRef(anatomy.rows)
  rowsRef.current = anatomy.rows
  const onFigureTap = useCallback((hit: AnatomyHit | null) => {
    const target = targetForTap(rowsRef.current, hit)
    if (target) {
      select()
      setRegion(target)
    }
  }, [])

  const animated = status === 'clip'
  const playing = animated && userPlaying && onScreen && docVisible
  const showControls = status === 'clip' || status === 'fallback'

  return (
    <div className={cn('flex flex-col gap-3', className)}>
      <div
        ref={setFrame}
        data-status={status}
        data-playing={playing || undefined}
        onPointerDown={(e) => {
          setTouched(true)
          drag.current = { x: e.clientX, y: e.clientY }
        }}
        onPointerMove={(e) => {
          const d = drag.current
          if (d && !free && Math.hypot(e.clientX - d.x, e.clientY - d.y) > 8) setFree(true)
        }}
        onPointerUp={() => (drag.current = null)}
        onPointerCancel={() => (drag.current = null)}
        className={cn(
          'relative isolate w-full overflow-hidden rounded-lg bg-surface light:bg-sunk',
          tall ? 'aspect-square' : compact ? 'aspect-[16/10]' : 'aspect-[4/3]',
        )}
      >
        {mounted && status !== 'error' && status !== 'none' && (
          <ViewerBoundary key={attempt} onError={onError}>
            <Suspense fallback={null}>
              <div
                role="img"
                aria-label={t.viewerLabel(L.text(exercise.name))}
                className={cn(
                  'absolute inset-0 transition-opacity duration-moderate',
                  ready ? 'opacity-100' : 'opacity-0',
                )}
              >
                <Viewer3D
                  clipId={exercise.animation}
                  primary={exercise.primary}
                  secondary={exercise.secondary}
                  playing={playing}
                  speed={speed}
                  preset={preset}
                  reframe={reframe}
                  active={onScreen && docVisible}
                  accent={colors.primary}
                  secondaryAccent={colors.secondary}
                  onStatus={onStatus}
                  onReady={onReady}
                  anatomy={mode}
                  workMap={anatomy.map}
                  showReasoningSplits={showSplits}
                  onFigureTap={onFigureTap}
                />
              </div>
            </Suspense>
          </ViewerBoundary>
        )}

        {/* Skeleton until the first frames are drawn. */}
        {!ready && status !== 'error' && status !== 'none' && (
          <div role="status" aria-live="polite" className="pointer-events-none absolute inset-0 bg-tonal">
            <span className="sr-only">{t.loading3d}</span>
          </div>
        )}

        {status === 'error' && (
          <div className="absolute inset-0 flex flex-col items-center justify-center gap-3 px-8 text-center">
            <CubeIcon aria-hidden className="size-10 text-ink-3" />
            <p className="max-w-[28ch] text-body text-ink-2">{t.viewerError}</p>
            <Button
              variant="secondary"
              onClick={() => {
                setReady(false)
                setAttempt((n) => n + 1)
                setStatus(initialStatus(exercise.animation))
              }}
            >
              {t.retry3d}
            </Button>
          </div>
        )}
        {status === 'none' && (
          <div className="absolute inset-0 flex flex-col items-center justify-center gap-1 px-8 text-center">
            <CubeIcon aria-hidden className="mb-2 size-10 text-ink-3" />
            <p className="text-label text-ink">{customNoDemo ? t.noCustomDemo : t.demoPreparing}</p>
          </div>
        )}

        {showControls && (
          <div className="pointer-events-none absolute inset-x-0 bottom-0 flex items-end justify-between gap-2 p-2">
            {status === 'clip' ? (
              <div className="pointer-events-auto flex items-center gap-2">
                <button
                  type="button"
                  aria-label={userPlaying ? t.pause : t.play}
                  title={userPlaying ? t.pause : t.play}
                  onClick={() => {
                    select()
                    setUserPlaying((p) => !p)
                  }}
                  className={overlayButton(OVERLAY_SIZE)}
                >
                  <AnimatePresence initial={false} mode="popLayout">
                    <m.span key={userPlaying ? 'pause' : 'play'} {...iconSwap} className="inline-grid place-items-center">
                      {userPlaying ? <PauseIcon weight="fill" /> : <PlayIcon weight="fill" />}
                    </m.span>
                  </AnimatePresence>
                </button>
                <button
                  type="button"
                  aria-label={t.speed(speed === 1 ? '1×' : `${formatNumber(0.5)}×`)}
                  aria-pressed={speed === 0.5}
                  onClick={() => {
                    select()
                    setSpeed((s) => (s === 1 ? 0.5 : 1))
                  }}
                  className={overlayButton(OVERLAY_PILL)}
                >
                  <bdi dir="ltr" className="num">
                    {speed === 1 ? '1×' : `${formatNumber(0.5)}×`}
                  </bdi>
                </button>
                <span className="sr-only-live" aria-live="polite">
                  {userPlaying ? t.playing : t.paused}
                </span>
              </div>
            ) : (
              <span />
            )}
            {ready && status === 'clip' && (
              // Shown whole or not at all: the zero-width first item makes a hint that
              // does not fit wrap onto a second line, which the fixed height clips away.
              // The pill keeps it readable where it lands on the dark machine frame.
              <span
                aria-hidden
                className={cn(
                  'flex h-[44px] min-w-0 flex-wrap items-center overflow-hidden text-[length:min(0.8125rem,15px)] text-ink-2 transition-opacity duration-moderate',
                  touched ? 'opacity-0' : 'opacity-100',
                )}
              >
                <span className="h-[44px] w-0" />
                <span className="inline-flex h-[30px] items-center gap-1.5 whitespace-nowrap rounded-full bg-bg/78 px-2.5">
                  <CubeIcon className="size-[16px] shrink-0" />
                  {t.dragHint}
                </span>
              </span>
            )}
          </div>
        )}
      </div>

      {status === 'fallback' && !customNoDemo && (
        <p className="-mt-1 flex items-start gap-2 text-caption text-ink-2">
          <InfoIcon aria-hidden className="mt-0.5 size-4 shrink-0 text-ink-3" />
          <span>
            <span className="font-semibold text-ink">{t.demoPreparing}.</span> {t.demoPreparingBody}
          </span>
        </p>
      )}
      {customNoDemo && (status === 'fallback' || status === 'none') && (
        <div className="-mt-1 flex flex-col items-start gap-1">
          <p className="flex items-start gap-2 text-caption text-ink-2">
            <InfoIcon aria-hidden className="mt-0.5 size-4 shrink-0 text-ink-3" />
            <span>
              <span className="font-semibold text-ink">{t.noCustomDemo}.</span> {t.noCustomDemoBody}
            </span>
          </p>
          {!compact && (
            <Button variant="ghost" className="-ms-4 h-auto! min-h-11 whitespace-normal! py-2" onClick={() => setPickDemo(true)}>
              {t.movesLikePick}
            </Button>
          )}
        </div>
      )}

      {status !== 'error' && status !== 'none' && (
        <AdaptiveSegmentedControl
          label={ta.modeLabel}
          value={mode}
          onValueChange={(v) => {
            select()
            setMode(v)
          }}
          options={ANATOMY_MODES.map((v) => ({ value: v, label: ta.modes[v] }))}
        />
      )}
      {status !== 'error' && status !== 'none' && mode === 'work' && <WorkMapLegend ramp={ramp} />}
      {status !== 'error' && status !== 'none' && mode !== 'clay' && (
        <p className="-mt-1 text-caption text-ink-3">{ta.tapHint}</p>
      )}

      {status !== 'error' && status !== 'none' && (
        <AdaptiveSegmentedControl<Preset | 'free'>
          label={t.camera}
          value={free ? 'free' : preset}
          onValueChange={(p) => {
            if (p === 'free') return
            setFree(false)
            setPreset(p)
            setReframe((n) => n + 1)
          }}
          options={PRESETS.map((p) => ({ value: p, label: t.presets[p], ariaLabel: t.presetAria[p] }))}
        />
      )}

      {below}

      {mode === 'clay' || status === 'error' || status === 'none' ? (
        <MuscleLegend exercise={exercise} compact={compact} labels={{ primary: t.primary, secondary: t.secondary, title: t.musclesLabel }} muscles={c.muscles} />
      ) : muscleList ? (
        <ExerciseMuscleList rows={anatomy.rows} cited={!!anatomy.map} ramp={ramp} onOpen={(row) => setRegion({ kind: 'row', row })} />
      ) : null}
      <RegionSheet target={region} ramp={ramp} onClose={() => setRegion(null)} />

      {customNoDemo && !compact && (
        <ExercisePickerSheet
          open={pickDemo}
          onOpenChange={setPickDemo}
          title={t.movesLikePick}
          onlyIds={getBuiltinIds()}
          allowCreate={false}
          onPick={(id) => void chooseDemo(id)}
        />
      )}
    </div>
  )
}

const overlayButton = (extra: string) =>
  cn(
    'press inline-flex items-center justify-center rounded-full bg-raised text-ink outline-offset-2',
    'light:ring-1 light:ring-line active:opacity-90',
    extra,
  )

/* ───────────────────────── legend ───────────────────────── */

function MuscleLegend({
  exercise,
  compact,
  labels,
  muscles,
}: {
  exercise: ExerciseDef
  compact?: boolean
  labels: { primary: string; secondary: string; title: string }
  muscles: Record<string, string>
}) {
  if (!exercise.primary.length && !exercise.secondary.length) return null
  const row = (label: string, list: string[], tone: 'primary' | 'secondary') =>
    list.length > 0 && (
      <div className="flex flex-wrap items-center gap-1.5">
        <span className="me-1 text-caption text-ink-3">{label}</span>
        {list.map((mId) => (
          <span
            key={mId}
            className={cn(
              'inline-flex h-7 items-center gap-1.5 rounded-full px-2.5 text-caption text-ink',
              tone === 'primary' ? 'bg-muscle/15' : 'bg-muscle-soft/15',
            )}
          >
            <span aria-hidden className={cn('size-2 rounded-full', tone === 'primary' ? 'bg-muscle' : 'bg-muscle-soft')} />
            {muscles[mId] ?? mId}
          </span>
        ))}
      </div>
    )
  return (
    <div role="group" aria-label={labels.title} className={cn('flex flex-col gap-2', compact && 'gap-1.5')}>
      {row(labels.primary, exercise.primary, 'primary')}
      {row(labels.secondary, exercise.secondary, 'secondary')}
    </div>
  )
}

/* ───────────────────────── error boundary ───────────────────────── */

class ViewerBoundary extends Component<{ children: ReactNode; onError: () => void }, { failed: boolean }> {
  state = { failed: false }
  static getDerivedStateFromError() {
    return { failed: true }
  }
  componentDidCatch(error: unknown) {
    console.warn('3D viewer failed', error)
    this.props.onError()
  }
  render() {
    return this.state.failed ? null : this.props.children
  }
}
