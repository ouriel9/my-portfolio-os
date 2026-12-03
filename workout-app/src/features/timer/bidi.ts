/**
 * Bidi guard for plain strings that mix Hebrew and number runs ("סט 3 · 80 ק״ג × 8").
 *
 * An LTR isolate alone is not enough: inside it, a Hebrew unit still pulls the following
 * number into an RTL run ("80 ק״ג × 8" renders as "80 8 × ק״ג"). So each number run is wrapped
 * in LRI…PDI and every Hebrew word inside it is followed by an LRM, which makes the next number
 * attach left-to-right (UAX #9 W7). Works in the DOM and in Android/iOS notification text.
 *
 * Strings that already contain isolates (U+2066–U+2069) are returned unchanged.
 */
const LRI = '\u2066'
const PDI = '\u2069'
const LRM = '\u200E'

const UNIT = String.raw`(?:ק״ג|ק"ג|ליב׳|שנ׳|דק׳|חזרות|kg|lb|reps|sec|s)(?!\p{L})`
const NUM = String.raw`[−+-]?\d[\d.,:]*`
/** A number, optional unit, then any "× number [unit]" continuations. */
const RUN = new RegExp(String.raw`${NUM}(?:\s*${UNIT})?(?:\s*[×x]\s*${NUM}(?:\s*${UNIT})?)*`, 'gu')
const HEBREW_WORD = /[\u0590-\u05FF]+/gu

/** Wrap one LTR run (numbers, units, "×") so it keeps its order inside Hebrew text. */
export function ltrRun(s: string): string {
  return `${LRI}${s.replace(HEBREW_WORD, (w) => w + LRM)}${PDI}`
}

/** Isolate every number run in a mixed-direction sentence. */
export function bidiSafe(text: string): string {
  if (!text || /[\u2066-\u2069]/u.test(text)) return text
  return text.replace(RUN, (m) => ltrRun(m))
}
