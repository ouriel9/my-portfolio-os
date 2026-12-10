#!/usr/bin/env node
// Gives the Connect IQ simulator Hebrew letters, for the Hebrew screenshots of
// .github/workflows/watch-shots.yml. CI only: nothing in the app uses it.
//
//   node sim-hebrew-fonts.mjs <device-dir> <fonts-dir> [<extra.ttf> ...]   survey, then patch
//   node sim-hebrew-fonts.mjs <device-dir> <fonts-dir> --restore
//
// The simulator draws the system fonts (FONT_XTINY .. FONT_LARGE) of newer devices from bitmap
// .cft files that have no Hebrew letters, so Hebrew comes out as replacement marks (Garmin's
// answer to the bug report: "Expected"); the watch itself has them. This points the text fonts
// of the device's "ww" font set (simulator.json) at a TrueType font that has Hebrew, at the em
// size of the bitmap font it replaces: first a TrueType font of the same font set (Garmin's
// RobotoCondensed-Bold, the family the watch uses), then any other one in <fonts-dir>, then the
// extra fonts given (copied into <fonts-dir>). The number fonts stay as they are. The original
// is kept as simulator.json.orig; --restore puts it back.
import fs from 'node:fs';
import path from 'node:path';

const [deviceDir, fontsDir, ...rest] = process.argv.slice(2);
if (!deviceDir || !fontsDir) {
  console.error('usage: sim-hebrew-fonts.mjs <device-dir> <fonts-dir> [<extra.ttf> ...] [--restore]');
  process.exit(2);
}
const simPath = path.join(deviceDir, 'simulator.json');
const origPath = simPath + '.orig';
if (rest.includes('--restore')) {
  if (fs.existsSync(origPath)) fs.copyFileSync(origPath, simPath);
  console.log('simulator.json restored');
  process.exit(0);
}

// What the Hebrew screens draw: the letters, the gershayim of ק״ג, and the rest of the text.
const HEBREW = [];
for (let c = 0x05d0; c <= 0x05ea; c++) HEBREW.push(c);
HEBREW.push(0x05f4);
const OTHERS = [...'0123456789:·×,.%+-/ ', ...'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz']
  .map((ch) => ch.codePointAt(0));
const NEEDED = [...HEBREW, ...OTHERS];

// ---- .cft (the simulator's bitmap fonts), as @markw65/monkeyc-optimizer reads them ----------
function readCft(file) {
  const b = fs.readFileSync(file);
  const v = new DataView(b.buffer, b.byteOffset, b.byteLength);
  const cmap = v.getUint32(8);
  const groups = [];
  const n = v.getUint32(cmap + 12);
  for (let i = 0, o = cmap + 16; i < n; i++, o += 12) groups.push([v.getUint32(o), v.getUint32(o + 4)]);
  return {
    height: v.getUint16(22),
    ascent: v.getUint16(24),
    internalLeading: v.getUint16(26),
    has: (c) => groups.some(([a, z]) => a <= c && c <= z),
  };
}

// ---- .ttf: the metrics and the character map --------------------------------------------
function readTtf(file) {
  const b = fs.readFileSync(file);
  const v = new DataView(b.buffer, b.byteOffset, b.byteLength);
  const tables = {};
  const count = v.getUint16(4);
  for (let i = 0; i < count; i++) {
    const r = 12 + 16 * i;
    tables[b.toString('latin1', r, r + 4)] = v.getUint32(r + 8);
  }
  const unitsPerEm = v.getUint16(tables.head + 18);
  const os2 = tables['OS/2'];
  const winAscent = os2 != null ? v.getUint16(os2 + 74) : 0;
  const winDescent = os2 != null ? v.getUint16(os2 + 76) : 0;
  // The best Unicode subtable: format 12 (full range), else format 4 (BMP).
  const cm = tables.cmap;
  let f4 = null;
  let f12 = null;
  for (let i = 0, n = v.getUint16(cm + 2); i < n; i++) {
    const r = cm + 4 + 8 * i;
    const platform = v.getUint16(r);
    const enc = v.getUint16(r + 2);
    const sub = cm + v.getUint32(r + 4);
    const unicode = platform === 0 || (platform === 3 && (enc === 1 || enc === 10));
    if (!unicode) continue;
    const format = v.getUint16(sub);
    if (format === 12 && f12 == null) f12 = sub;
    if (format === 4 && f4 == null) f4 = sub;
  }
  function glyph4(c) {
    const segX2 = v.getUint16(f4 + 6);
    const ends = f4 + 14;
    const starts = ends + segX2 + 2;
    const deltas = starts + segX2;
    const ranges = deltas + segX2;
    for (let s = 0; s < segX2; s += 2) {
      if (v.getUint16(ends + s) < c) continue;
      const start = v.getUint16(starts + s);
      if (start > c) return 0;
      const delta = v.getUint16(deltas + s);
      const ro = v.getUint16(ranges + s);
      if (ro === 0) return (c + delta) & 0xffff;
      const g = v.getUint16(ranges + s + ro + 2 * (c - start));
      return g === 0 ? 0 : (g + delta) & 0xffff;
    }
    return 0;
  }
  function glyph12(c) {
    for (let i = 0, n = v.getUint32(f12 + 12); i < n; i++) {
      const o = f12 + 16 + 12 * i;
      if (v.getUint32(o) <= c && c <= v.getUint32(o + 4)) return v.getUint32(o + 8) + c - v.getUint32(o);
    }
    return 0;
  }
  const has = (c) => (f12 != null ? glyph12(c) : f4 != null ? glyph4(c) : 0) !== 0;
  return { unitsPerEm, winAscent, winDescent, has };
}

const missing = (font, codes) => codes.filter((c) => !font.has(c));
const show = (codes) => codes.map((c) => String.fromCodePoint(c)).join('');

const sim = JSON.parse(fs.readFileSync(fs.existsSync(origPath) ? origPath : simPath, 'utf8'));
const ppi = Number(sim.ppi);
const ww = sim.fonts.find((s) => s.fontSet === 'ww');
if (!ww || !(ppi > 0)) {
  console.error('simulator.json: no "ww" font set or no ppi');
  process.exit(1);
}

// Which font set the device gives Hebrew (compiler.json).
try {
  const compiler = JSON.parse(fs.readFileSync(path.join(deviceDir, 'compiler.json'), 'utf8'));
  const sets = new Set();
  for (const part of compiler.partNumbers ?? []) {
    for (const l of part.languages ?? []) if (l.code === 'heb') sets.add(l.fontSet);
  }
  console.log(`Hebrew font set (compiler.json): ${[...sets].join(', ') || 'none listed'}`);
} catch (e) {
  console.log(`compiler.json: ${e.message}`);
}

// The survey: every font in the package that has the Hebrew letters.
const names = fs.readdirSync(fontsDir).sort();
const cftWithHebrew = [];
for (const n of names.filter((n) => n.toLowerCase().endsWith('.cft'))) {
  try {
    const f = readCft(path.join(fontsDir, n));
    if (missing(f, HEBREW).length === 0) cftWithHebrew.push(`${n} (height ${f.height})`);
  } catch {
    // not a font this reader knows
  }
}
console.log(`Bitmap fonts with Hebrew: ${cftWithHebrew.length ? cftWithHebrew.join(', ') : 'none'}`);
const ttfs = [];
for (const n of names.filter((n) => n.toLowerCase().endsWith('.ttf'))) {
  try {
    const f = readTtf(path.join(fontsDir, n));
    const gaps = missing(f, NEEDED);
    console.log(`TrueType ${n}: ${gaps.length ? `missing ${JSON.stringify(show(gaps))}` : 'has every letter needed'}`);
    ttfs.push({ base: path.basename(n, path.extname(n)), file: path.join(fontsDir, n), font: f, gaps });
  } catch (e) {
    console.log(`TrueType ${n}: unreadable (${e.message})`);
  }
}

// The replacement: the set's own TrueType fonts first (bold before regular), then the others,
// then the extra ones.
const own = ww.fonts.filter((f) => f.type === 'system_ttf' || f.type === 'ttf').map((f) => f.filename);
const order = (t) => {
  const i = own.indexOf(t.base);
  return i < 0 ? 1000 : i;
};
let pick = ttfs.filter((t) => t.gaps.length === 0).sort((a, b) => order(a) - order(b))[0];
for (const extra of rest) {
  if (pick) break;
  try {
    const f = readTtf(extra);
    const gaps = missing(f, NEEDED);
    console.log(`TrueType ${extra}: ${gaps.length ? `missing ${JSON.stringify(show(gaps))}` : 'has every letter needed'}`);
    if (gaps.length === 0) {
      const base = 'watchshots-' + path.basename(extra, path.extname(extra));
      fs.copyFileSync(extra, path.join(fontsDir, base + '.ttf'));
      pick = { base, file: extra, font: f, gaps };
    }
  } catch (e) {
    console.log(`TrueType ${extra}: unreadable (${e.message})`);
  }
}
if (!pick) {
  console.error('No TrueType font with every letter needed: the Hebrew shots keep the simulator fonts.');
  process.exit(1);
}
console.log(`Hebrew text font: ${pick.base} (units per em ${pick.font.unitsPerEm}, ppi ${ppi})`);

// Each text font of the set whose bitmap lacks Hebrew: the TrueType font at the same em
// (the bitmap's height less its internal leading). A TrueType size is in points: px = size * ppi / 72.
if (!fs.existsSync(origPath)) fs.copyFileSync(simPath, origPath);
const rows = [];
ww.fonts = ww.fonts.map((entry) => {
  if (entry.type != null || /number/i.test(entry.name)) return entry;
  const file = path.join(fontsDir, entry.filename + '.cft');
  if (!fs.existsSync(file)) return entry;
  const cft = readCft(file);
  if (missing(cft, HEBREW).length === 0) return entry;
  const em = cft.height - cft.internalLeading;
  const size = Math.round(((em * 72) / ppi) * 10000) / 10000;
  rows.push(`  ${entry.name.padEnd(16)} ${entry.filename} (height ${cft.height}, ascent ${cft.ascent}, ` +
    `leading ${cft.internalLeading}) -> ${pick.base} ${size} pt (em ${em} px)`);
  return { filename: pick.base, name: entry.name, size, type: 'ttf' };
});
fs.writeFileSync(simPath, JSON.stringify(sim, null, 2) + '\n');
console.log(`simulator.json: ${rows.length} fonts of the "ww" set now draw Hebrew:`);
for (const r of rows) console.log(r);
