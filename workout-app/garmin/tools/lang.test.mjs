#!/usr/bin/env node
// The language of the watch's own words (source/Txt.mc, Words): each non-idle state names the
// phone app's language (`lg`: "he" | "en" | "fr"; "en" when the lifter asked for the watch in
// English). The watch shows its words in it, keeps it for the next start, and before any `lg`
// uses the language of the strings its own system language picked (LangCode). Under a system
// language whose fonts lack Hebrew or French (Chinese, Japanese, Korean, Thai, Vietnamese) the
// words stay English. Runs source/Session.mc, Txt.mc and TennisRun.mc as JavaScript
// (tools/watch-sim.mjs), with the string tables of resources/txt.
//
// Usage: node workout-app/garmin/tools/lang.test.mjs   (exit code 1 on a failure)

import { LANGUAGE, makeSim, rest, runner } from './watch-sim.mjs'
import { tables } from './gen-txt.mjs'

const t = runner('lang')
const T = tables()
const words = (x) => ({ lang: x.s.txt.lang, rtl: x.s.txt.rtl, rest: x.s.txt.restLabel })
const as = (code) => ({ lang: code, rtl: code === 'he', rest: T[code].Rest })

t.test('no `lg` yet: the language of the strings the watch picked', () => {
  t.eq('English base', words(makeSim()), as('en'))
  t.eq('resources-heb', words(makeSim({ langCode: 'he', systemLanguage: LANGUAGE.HEB })), as('he'))
  t.eq('resources-fre', words(makeSim({ langCode: 'fr', systemLanguage: LANGUAGE.FRE })), as('fr'))
})

t.test("a state's `lg` builds the words again, and is kept", () => {
  const x = makeSim().deliver()
  x.state(rest({ lg: 'he' }))
  t.eq('Hebrew', words(x), as('he'))
  t.eq('kept for the next start', x.env.storage.lg, 'he')
  x.state(rest({ rv: 11, lg: 'fr' }))
  t.eq('French', words(x), as('fr'))
  x.state(rest({ rv: 12, w: '', r: 8, lg: 'he' }))
  t.eq('the target line in Hebrew', x.s.target, `8 ${T.he.RepsUnit}`)
  x.state(rest({ rv: 13, w: '', r: 8, lg: 'fr' }))
  t.eq('the target line in the new words', x.s.target, `8 ${T.fr.RepsUnit}`)
  x.state(rest({ rv: 14, lg: 'en' }))
  t.eq('"en" (the watch in English)', words(x), as('en'))
  t.eq('kept', x.env.storage.lg, 'en')
})

t.test('a state without `lg` (idle, an older phone) keeps the language shown', () => {
  const x = makeSim().deliver()
  x.state(rest({ lg: 'fr' }))
  const txt = x.s.txt
  x.state(rest({ rv: 11 }))
  t.eq('an older phone: French stays', [words(x), x.s.txt === txt], [as('fr'), true])
  x.state({ ph: 'idle', rv: 12 })
  t.eq('idle: French stays', words(x), as('fr'))
  t.eq('the same `lg` again builds nothing', (x.state(rest({ rv: 13, lg: 'fr' })), x.s.txt === txt), true)
})

t.test('the next start uses the kept `lg`, before the phone speaks', () => {
  const x = makeSim().deliver()
  x.state(rest({ lg: 'he' }))
  const y = makeSim({ storage: x.env.storage, langCode: 'fr', systemLanguage: LANGUAGE.FRE })
  t.eq('Hebrew over the French strings the watch picked', words(y), as('he'))
})

t.test("fonts without Hebrew or French: English, and the phone's `lg` is still kept", () => {
  for (const [name, sl] of Object.entries(LANGUAGE).filter(([k]) => ['CHS', 'CHT', 'JPN', 'KOR', 'THA', 'VIE'].includes(k))) {
    const x = makeSim({ systemLanguage: sl }).deliver()
    x.state(rest({ lg: 'he' }))
    t.eq(`${name}: lg "he" shows English`, words(x), as('en'))
    x.state(rest({ rv: 11, lg: 'fr' }))
    t.eq(`${name}: lg "fr" shows English`, words(x), as('en'))
    t.eq(`${name}: kept`, x.env.storage.lg, 'fr')
  }
  t.eq('Hebrew system language: Hebrew', (() => {
    const x = makeSim({ systemLanguage: LANGUAGE.HEB }).deliver()
    x.state(rest({ lg: 'he' }))
    return words(x)
  })(), as('he'))
})

t.test('an unknown `lg` is English', () => {
  const x = makeSim({ langCode: 'he', systemLanguage: LANGUAGE.HEB }).deliver()
  x.state(rest({ lg: 'de' }))
  t.eq('"de"', words(x), as('en'))
  const y = makeSim({ storage: { lg: 'xx' } })
  t.eq('a kept "xx"', words(y), as('en'))
})

t.test('tennis follows the language of the watch words', () => {
  const x = makeSim().deliver()
  t.eq('English', [x.TennisRun.txt().lang, x.TennisRun.txt().title, x.TennisRun.txt().rtl], ['en', T.en.TnTitle, false])
  x.state(rest({ lg: 'fr' }))
  t.eq('French', [x.TennisRun.txt().lang, x.TennisRun.txt().whoServes], ['fr', T.fr.TnWhoServes])
  x.state(rest({ rv: 11, lg: 'he' }))
  t.eq('Hebrew', [x.TennisRun.txt().lang, x.TennisRun.txt().whoServes, x.TennisRun.txt().rtl], ['he', T.he.TnWhoServes, true])
})

t.test('every language has every word', () => {
  for (const code of ['he', 'fr']) {
    t.eq(`${code}: the ids of the English table`, Object.keys(T[code]), Object.keys(T.en))
  }
})

t.done()
