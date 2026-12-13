/**
 * The one-time Samsung tip (V3-WORKOUT-UX §4.5): on One UI the card shows on the lock screen only
 * when the lock-screen notification style is "Details". Shown once, the first time focus mode starts
 * on a Samsung phone in the app. `[לפתיחת ההגדרות]` opens the system settings (no public intent opens
 * the lock-screen style), `[הבנתי]` closes it. Never blocks: the screen works behind it.
 */
import { useEffect, useState } from 'react'
import { useStrings } from '@/i18n'
import { getWorkoutSession } from '@/native/workoutSession'
import { Button } from '@/ui/Button'
import { Sheet } from '@/ui/Sheet'
import { focusStrings } from '../strings'

const KEY = 'spotter.samsungTipShown'

/** A Samsung phone, from the WebView's user agent ("SM-S918B", "Samsung"). */
export function isSamsungUA(ua: string): boolean {
  return /\bSM-[A-Z]\d/i.test(ua) || /samsung/i.test(ua)
}

function shown(): boolean {
  try {
    return localStorage.getItem(KEY) === '1'
  } catch {
    return true
  }
}

function markShown() {
  try {
    localStorage.setItem(KEY, '1')
  } catch {
    /* no storage: it may show again, which is harmless */
  }
}

export function SamsungTip() {
  const t = useStrings(focusStrings)
  const bridge = getWorkoutSession()
  const [open, setOpen] = useState(false)
  useEffect(() => {
    if (!bridge.available || typeof navigator === 'undefined' || !isSamsungUA(navigator.userAgent) || shown()) return
    // After the screen has settled: the tip is a sheet over a working screen, not a gate.
    const h = setTimeout(() => {
      markShown()
      setOpen(true)
    }, 1200)
    return () => clearTimeout(h)
  }, [bridge])
  if (!bridge.available) return null
  return (
    <Sheet
      open={open}
      onOpenChange={setOpen}
      title={t.samsungTipTitle}
      footer={
        <div className="flex flex-col gap-2">
          <Button
            size="lg"
            block
            onClick={() => {
              setOpen(false)
              void bridge.openSettings().catch(() => undefined)
            }}
          >
            {t.samsungTipOpen}
          </Button>
          <Button variant="secondary" size="lg" block onClick={() => setOpen(false)}>
            {t.samsungTipOk}
          </Button>
        </div>
      }
    >
      <p className="pb-2 text-[18px] leading-snug text-ink">{t.samsungTip}</p>
    </Sheet>
  )
}
