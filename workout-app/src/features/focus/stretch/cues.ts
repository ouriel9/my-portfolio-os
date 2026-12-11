/**
 * The guided-stretching cues (V3-SPEC §9.5), played on the phone per Settings › "Timer sounds" /
 * "Timer vibration" (`restSound` / `restVibration`). Tones are WebAudio (never exclusive audio focus).
 *
 * | Event                       | Sound                        | Haptic     |
 * |-----------------------------|------------------------------|------------|
 * | hold starts                 | one short high tone          | tap        |
 * | PNF push → relax, a segment | one soft mid tone            | select     |
 * | hold ends → side switch     | two tones                    | double tap |
 * | hold ends otherwise         | one soft mid tone            | select     |
 * | countdown ends → next item  | the A5-A5-E6 rest-over beep  | success    |
 * | session done                | the beep, then a rising tone | success    |
 * | 3-2-1 (Settings, off)       | a short quiet tick           | none       |
 */
import { playRestOverBeep, playTones } from '@/features/timer/cue'
import { select, success, tap } from '@/native/haptics'
import type { TransitionCue } from './model'

export type StretchCue = TransitionCue | 'sub' | 'tick'

export interface CuePrefs {
  sound: boolean
  vibration: boolean
}

const HIGH = 1318.5 // E6
const MID = 659.25 // E5
const SWITCH = 880 // A5

export function playStretchCue(cue: StretchCue, prefs: CuePrefs): void {
  if (prefs.sound) {
    switch (cue) {
      case 'holdStart':
        playTones([{ f: HIGH, len: 0.12 }])
        break
      case 'sub':
      case 'holdEnd':
        playTones([{ f: MID, len: 0.16, type: 'triangle' }], 0.22)
        break
      case 'switch':
        playTones([
          { f: SWITCH, len: 0.11, gap: 0.08 },
          { f: SWITCH, len: 0.11 },
        ])
        break
      case 'nextItem':
        playRestOverBeep()
        break
      case 'done':
        playRestOverBeep()
        setTimeout(() => playTones([{ f: MID, to: HIGH, len: 0.36, type: 'triangle' }], 0.24), 620)
        break
      case 'tick':
        playTones([{ f: 1000, len: 0.04 }], 0.14)
        break
    }
  }
  if (prefs.vibration) {
    switch (cue) {
      case 'holdStart':
        tap()
        break
      case 'sub':
      case 'holdEnd':
        select()
        break
      case 'switch':
        tap()
        setTimeout(tap, 140)
        break
      case 'nextItem':
      case 'done':
        success()
        break
      case 'tick':
        break
    }
  }
}
