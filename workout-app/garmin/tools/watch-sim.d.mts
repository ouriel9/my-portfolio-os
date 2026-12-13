// Types of the one export of watch-sim.mjs that TypeScript uses (src/features/focus/watchCycle.sim.test.ts).
// The Monkey C classes run as plain JavaScript objects, so their fields are read as `any`.

/** A Communications.ConnectionListener as Link.mc and Session.mc give it to transmit. */
export interface McListener {
  onComplete(): void
  onError(): void
}

export type McRadio = (msg: Record<string, unknown>, listener: McListener) => void

export interface RadioEnv {
  /** System.getTimer(). */
  now: number
  /** System.getDeviceSettings().phoneConnected. */
  connected: boolean
  /** Feedback calls, by name ("start", "done", "nope", "override", "tap", ...). */
  vib: string[]
  /** WatchUi.pushView: menus and confirmations. */
  views: Array<{ items?: Array<{ id: number }> }>
  /** Application.Storage. */
  storage: Record<string, unknown>
  /** Storage keys whose setValue throws, as on a full storage. */
  full?: string[]
  /** System.exit() was called. */
  exited?: boolean
  epochS?: () => number
  radio?: McRadio
}

export interface RadioWatch {
  env: RadioEnv
  /** Proto's PH_* phase codes. */
  P: Record<string, number>
  Proto: any
  ButtonMap: Record<string, number>
  MenuModel: any
  Clock: any
  Sync: any
  Cycle: any
  reset(o: { now: number; epochS: () => number; radio: McRadio }): void
  /** A new Session on the same storage, started (its hello goes out). */
  launch(): any
}

export function makeRadioWatch(): RadioWatch
