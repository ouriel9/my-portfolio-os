// Dev helper: screenshot one route. Usage: node scripts/shot.mjs <url> <out.png> [he|en] [dark|light] [waitMs]
import { chromium } from 'playwright'
const [,, url, out, locale='he', theme='dark', wait='6000'] = process.argv
const b = await chromium.launch()
const p = await b.newPage({ viewport: { width: 390, height: 844 }, deviceScaleFactor: 1 })
const base = url.split('#')[0]
await p.goto(base + '#/dev/ui')
await p.evaluate(([l, t]) => { localStorage.setItem('forma.locale', l); localStorage.setItem('forma.settings.mirror', JSON.stringify({ theme: t })); localStorage.setItem('forma.dev.skipOnboarding', '1') }, [locale, theme])
await p.goto(url)
await p.waitForTimeout(Number(wait))
await p.screenshot({ path: out })
await b.close()
