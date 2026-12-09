/**
 * In-app "rest over" cue: a short synthesized beep (WebAudio, no asset) and a haptic.
 * Same melody as the Android notification sound (res/raw/rest_done.wav): A5 · A5 · E6,
 * 140 ms each with 90 ms gaps, so the cue sounds the same in and out of the app.
 *
 * Browsers only let an AudioContext start from a user gesture, so `unlockAudio()` runs on the
 * first pointerdown after init (the tap that completed the set is enough).
 */
import { success } from '@/native/haptics'

type Ctx = AudioContext
let ctx: Ctx | null = null

function getCtx(): Ctx | null {
  if (ctx) return ctx
  try {
    const AC: typeof AudioContext | undefined =
      typeof window !== 'undefined'
        ? (window.AudioContext ?? (window as unknown as { webkitAudioContext?: typeof AudioContext }).webkitAudioContext)
        : undefined
    if (!AC) return null
    ctx = new AC({ latencyHint: 'interactive' })
  } catch {
    ctx = null
  }
  return ctx
}

/** Create/resume the AudioContext inside a user gesture. Cheap; safe to call often. */
export function unlockAudio() {
  const c = getCtx()
  if (c && c.state === 'suspended') void c.resume().catch(() => undefined)
}

const NOTES = [880, 880, 1318.5] // A5, A5, E6
const TONE = 0.14
const GAP = 0.09

/** Plays the three-beep cue. Silent no-op when audio is unavailable or still locked. */
export function playRestOverBeep(volume = 0.32) {
  const c = getCtx()
  if (!c) return
  if (c.state === 'suspended') void c.resume().catch(() => undefined)
  try {
    const out = c.createGain()
    out.gain.value = volume
    out.connect(c.destination)
    let t = c.currentTime + 0.02
    for (const f of NOTES) {
      const g = c.createGain()
      g.gain.setValueAtTime(0, t)
      g.gain.linearRampToValueAtTime(1, t + 0.008) // 8 ms ramps: no clicks
      g.gain.setValueAtTime(1, t + TONE - 0.008)
      g.gain.linearRampToValueAtTime(0, t + TONE)
      g.connect(out)
      // Fundamental + a quiet octave: same timbre as the native WAV.
      for (const [mult, amp] of [
        [1, 0.8],
        [2, 0.2],
      ] as const) {
        const o = c.createOscillator()
        const a = c.createGain()
        o.type = 'sine'
        o.frequency.value = f * mult
        a.gain.value = amp
        o.connect(a)
        a.connect(g)
        o.start(t)
        o.stop(t + TONE + 0.01)
      }
      t += TONE + GAP
    }
    setTimeout(() => out.disconnect(), (t - c.currentTime + 0.2) * 1000)
  } catch {
    /* audio graph failed: the visual flash + haptic still play */
  }
}

const CHIME = [659.25, 987.77] // E5 → B5: two rising notes
/**
 * The record chime (V3-WORKOUT-UX §3.5): two rising notes, softer and shorter than the rest-end
 * cue so the two never read as the same thing. Silent no-op when audio is unavailable.
 */
export function playRecordChime(volume = 0.26) {
  const c = getCtx()
  if (!c) return
  if (c.state === 'suspended') void c.resume().catch(() => undefined)
  try {
    const out = c.createGain()
    out.gain.value = volume
    out.connect(c.destination)
    let t = c.currentTime + 0.02
    for (const f of CHIME) {
      const g = c.createGain()
      g.gain.setValueAtTime(0, t)
      g.gain.linearRampToValueAtTime(1, t + 0.01)
      g.gain.exponentialRampToValueAtTime(0.001, t + 0.32)
      g.connect(out)
      const o = c.createOscillator()
      o.type = 'triangle'
      o.frequency.value = f
      o.connect(g)
      o.start(t)
      o.stop(t + 0.34)
      t += 0.12
    }
    setTimeout(() => out.disconnect(), (t - c.currentTime + 0.5) * 1000)
  } catch {
    /* no audio: the card's colour and the haptic still mark the record */
  }
}

/** Sound and/or haptic, per settings. The visual flash is the RestDock's job. */
export function playRestOverCue(opts: { sound: boolean; vibration: boolean }) {
  if (opts.sound) playRestOverBeep()
  if (opts.vibration) success()
}

/** One note of `playTones`: frequency (Hz), length (s), a gap after it (s) and its own level 0..1. */
export interface ToneNote {
  f: number
  len: number
  gap?: number
  level?: number
  /** Glide to this frequency over the note (a rising tone). */
  to?: number
  type?: OscillatorType
}

/**
 * Plays a short sequence of synthesized notes (the guided-stretching cues, V3-SPEC §9.5). WebAudio
 * only: no media element, so it never asks for exclusive audio focus. Silent no-op when audio is
 * unavailable or still locked.
 */
export function playTones(notes: readonly ToneNote[], volume = 0.28) {
  const c = getCtx()
  if (!c || !notes.length) return
  if (c.state === 'suspended') void c.resume().catch(() => undefined)
  try {
    const out = c.createGain()
    out.gain.value = volume
    out.connect(c.destination)
    let t = c.currentTime + 0.02
    for (const n of notes) {
      const g = c.createGain()
      const peak = n.level ?? 1
      g.gain.setValueAtTime(0, t)
      g.gain.linearRampToValueAtTime(peak, t + 0.008)
      g.gain.setValueAtTime(peak, t + Math.max(0.01, n.len - 0.02))
      g.gain.linearRampToValueAtTime(0, t + n.len)
      g.connect(out)
      const o = c.createOscillator()
      o.type = n.type ?? 'sine'
      o.frequency.setValueAtTime(n.f, t)
      if (n.to != null) o.frequency.linearRampToValueAtTime(n.to, t + n.len)
      o.connect(g)
      o.start(t)
      o.stop(t + n.len + 0.01)
      t += n.len + (n.gap ?? 0)
    }
    setTimeout(() => out.disconnect(), (t - c.currentTime + 0.3) * 1000)
  } catch {
    /* no audio: the haptic and the screen still mark the moment */
  }
}
