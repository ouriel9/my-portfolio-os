#!/usr/bin/env python3
"""Hebrew letters for the Connect IQ simulator, for the Hebrew screenshots of
.github/workflows/watch-shots.yml. CI only: nothing in the app uses it. Needs fontTools.

  python3 sim-hebrew-fonts.py <device-dir> <fonts-dir>             survey, build, patch
  python3 sim-hebrew-fonts.py <device-dir> <fonts-dir> --restore

The simulator draws the system fonts (FONT_XTINY .. FONT_LARGE) of newer devices from bitmap
.cft files that have no Hebrew letters, so Hebrew comes out as replacement marks (Garmin's
answer to the bug report: "Expected"); the watch has them, in its Roboto Condensed. The font
package has Roboto Condensed only as a TrueType font without Hebrew either, and Garmin's Swiss
721 with Hebrew. So this builds a stand-in: the TrueType Roboto Condensed Bold of the device's
"ww" font set, plus the Hebrew letters of the first font of the package that has them, brought
to Roboto's cap height and narrowed as much as Roboto Condensed is narrower than that font. One
copy per bitmap font, with that font's height and ascent, so text keeps the bitmap's size and
the lines keep its spacing. The text fonts of the "ww" set (simulator.json) then point at the
copies; the number fonts stay. The Latin letters and digits are Roboto Condensed's own outlines
rather than the bitmaps', and the Hebrew letters are an estimate of the watch's. The original
simulator.json is kept as simulator.json.orig; --restore puts it back.
"""
import io
import json
import os
import re
import shutil
import struct
import sys

HEBREW = list(range(0x05D0, 0x05EB)) + [0x05F3, 0x05F4]  # the letters, geresh, gershayim
NEEDED_HEBREW = list(range(0x05D0, 0x05EB)) + [0x05F4]
LATIN = [ord(c) for c in '0123456789:·×,.%+-/ ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz']
SAMPLE = [ord(c) for c in 'abcdefghijklmnopqrstuvwxyz0123456789']


def say(*a):
    print(*a, flush=True)


def read_cft(path):
    """A .cft bitmap font's metrics and character ranges (as @markw65/monkeyc-optimizer reads it)."""
    with open(path, 'rb') as f:
        b = f.read()
    cmap = struct.unpack_from('>I', b, 8)[0]
    height, ascent, leading = struct.unpack_from('>HHH', b, 22)
    n = struct.unpack_from('>I', b, cmap + 12)[0]
    groups = [struct.unpack_from('>II', b, cmap + 16 + 12 * i) for i in range(n)]
    return {'height': height, 'ascent': ascent, 'leading': leading,
            'has': lambda c: any(a <= c <= z for a, z in groups)}


def main():
    args = [a for a in sys.argv[1:] if not a.startswith('--')]
    if len(args) != 2:
        say(__doc__)
        return 2
    device_dir, fonts_dir = args
    sim_path = os.path.join(device_dir, 'simulator.json')
    orig_path = sim_path + '.orig'
    if '--restore' in sys.argv:
        if os.path.exists(orig_path):
            shutil.copyfile(orig_path, sim_path)
        say('simulator.json restored')
        return 0

    from fontTools.pens.cu2quPen import Cu2QuPen
    from fontTools.pens.recordingPen import DecomposingRecordingPen
    from fontTools.pens.transformPen import TransformPen
    from fontTools.pens.ttGlyphPen import TTGlyphPen
    from fontTools.ttLib import TTFont

    with open(orig_path if os.path.exists(orig_path) else sim_path, encoding='utf-8') as f:
        sim = json.load(f)
    ppi = float(sim['ppi'])
    ww = next(s for s in sim['fonts'] if s['fontSet'] == 'ww')
    try:
        with open(os.path.join(device_dir, 'compiler.json'), encoding='utf-8') as f:
            compiler = json.load(f)
        sets = sorted({l['fontSet'] for p in compiler.get('partNumbers', [])
                       for l in p.get('languages', []) if l.get('code') == 'heb'})
        say('Hebrew font set (compiler.json):', ', '.join(sets) or 'none listed')
    except (OSError, ValueError, KeyError) as e:
        say('compiler.json:', e)

    # The survey.
    names = sorted(os.listdir(fonts_dir))
    with_hebrew = []
    for n in names:
        if n.lower().endswith('.cft'):
            try:
                c = read_cft(os.path.join(fonts_dir, n))
                if all(c['has'](x) for x in NEEDED_HEBREW):
                    with_hebrew.append('%s (height %d)' % (n, c['height']))
            except (OSError, struct.error):
                pass
    say('Bitmap fonts with Hebrew:', ', '.join(with_hebrew) or 'none')
    ttfs = {}
    for n in names:
        if not n.lower().endswith('.ttf') or n.startswith('watchshots-'):
            continue
        try:
            font = TTFont(os.path.join(fonts_dir, n))
        except Exception as e:  # noqa: BLE001 - a font this reader cannot open
            say('TrueType %s: unreadable (%s)' % (n, e))
            continue
        cmap = font.getBestCmap() or {}
        os2 = font['OS/2'] if 'OS/2' in font else None
        hhea = font['hhea']
        missing = ''.join(chr(c) for c in NEEDED_HEBREW + LATIN if c not in cmap)
        say('TrueType %s: upm %d, hhea %d/%d/%d, win %s/%s, %s' % (
            n, font['head'].unitsPerEm, hhea.ascent, hhea.descent, hhea.lineGap,
            os2.usWinAscent if os2 else '-', os2.usWinDescent if os2 else '-',
            'missing ' + repr(missing) if missing else 'has every letter needed'))
        ttfs[os.path.splitext(n)[0]] = (font, cmap)

    # The base: Roboto Condensed Bold, else the set's first TrueType font with the Latin
    # letters; the Hebrew: the set's first font with Hebrew, else the package's.
    own = [f['filename'] for f in ww['fonts'] if f.get('type') in ('system_ttf', 'ttf')]
    ordered = [n for n in own if n in ttfs] + [n for n in ttfs if n not in own]
    roboto = [n for n in ordered if re.search('roboto.*condensed.*bold', n, re.I)]
    base_name = next((n for n in roboto + ordered if all(c in ttfs[n][1] for c in LATIN)), None)
    heb_name = next((n for n in ordered if all(c in ttfs[n][1] for c in NEEDED_HEBREW)), None)
    if heb_name is None:
        say('No TrueType font with Hebrew letters: the Hebrew shots keep the simulator fonts.')
        return 1
    built = None
    if base_name is not None and base_name != heb_name and 'glyf' in ttfs[base_name][0]:
        try:
            built = merge(ttfs[base_name], ttfs[heb_name], TTGlyphPen, TransformPen, Cu2QuPen,
                          DecomposingRecordingPen)
            say('Stand-in: %s with the Hebrew letters of %s (%s)' % (base_name, heb_name, built[1]))
        except Exception as e:  # noqa: BLE001 - fall back to the Hebrew font as it is
            say('Could not add Hebrew to %s (%s); using %s as it is' % (base_name, e, heb_name))
    if built is None:
        out = io.BytesIO()
        ttfs[heb_name][0].save(out)
        built = (out.getvalue(), 'as it is')
        say('Stand-in: %s' % heb_name)

    # One copy per bitmap font: its em (height less internal leading) as the size, its
    # ascent and descent as the font's, so the simulator gives it the bitmap's height.
    if not os.path.exists(orig_path):
        shutil.copyfile(sim_path, orig_path)
    rows = []
    made = {}
    entries = []
    for entry in ww['fonts']:
        cft_path = os.path.join(fonts_dir, entry['filename'] + '.cft')
        if entry.get('type') is not None or re.search('number', entry['name'], re.I) \
                or not os.path.exists(cft_path):
            entries.append(entry)
            continue
        cft = read_cft(cft_path)
        if all(cft['has'](c) for c in NEEDED_HEBREW):
            entries.append(entry)
            continue
        em = cft['height'] - cft['leading']
        out_name = 'watchshots-' + entry['filename']
        if out_name not in made:
            font = TTFont(io.BytesIO(built[0]))
            upm = font['head'].unitsPerEm
            asc = round(cft['ascent'] * upm / em)
            desc = round((cft['height'] - cft['ascent']) * upm / em)
            font['hhea'].ascent, font['hhea'].descent, font['hhea'].lineGap = asc, -desc, 0
            if 'OS/2' in font:
                os2 = font['OS/2']
                os2.sTypoAscender, os2.sTypoDescender, os2.sTypoLineGap = asc, -desc, 0
                os2.usWinAscent, os2.usWinDescent = asc, desc
            font.save(os.path.join(fonts_dir, out_name + '.ttf'))
            made[out_name] = True
        size = round(em * 72 / ppi, 4)
        rows.append('  %-16s %s (height %d, ascent %d, leading %d) -> %s %s pt (em %d px)' % (
            entry['name'], entry['filename'], cft['height'], cft['ascent'], cft['leading'],
            out_name, size, em))
        entries.append({'filename': out_name, 'name': entry['name'], 'size': size, 'type': 'ttf'})
    ww['fonts'] = entries
    with open(sim_path, 'w', encoding='utf-8') as f:
        json.dump(sim, f, indent=2, ensure_ascii=False)
        f.write('\n')
    say('simulator.json: %d fonts of the "ww" set now draw Hebrew:' % len(rows))
    for r in rows:
        say(r)
    return 0


def merge(base, heb, TTGlyphPen, TransformPen, Cu2QuPen, DecomposingRecordingPen):
    """The base font (glyf outlines) with the Hebrew letters of `heb`, scaled to the base's cap
    height and narrowed by the ratio of the two fonts' Latin widths. Returns (bytes, note)."""
    font, cmap = base
    hfont, hcmap = heb
    upm, hupm = font['head'].unitsPerEm, hfont['head'].unitsPerEm  # for the note
    gs, hgs = font.getGlyphSet(), hfont.getGlyphSet()

    def cap(glyphset, cm):
        rec = DecomposingRecordingPen(glyphset)
        glyphset[cm[ord('H')]].draw(rec)
        ys = [pt[1] for _op, pts in rec.value for pt in pts if pt is not None]
        return max(ys)

    def mean_width(glyphset, cm):
        return sum(glyphset[cm[c]].width for c in SAMPLE) / len(SAMPLE)

    # The Hebrew font's units to the base's, its cap height brought to the base's; then as
    # much narrower as the base's Latin letters are than its own at that scale.
    k = cap(gs, cmap) / cap(hgs, hcmap)
    narrow = max(0.6, min(1.0, mean_width(gs, cmap) / (mean_width(hgs, hcmap) * k)))
    sx, sy = k * narrow, k
    glyf, hmtx = font['glyf'], font['hmtx']
    order = list(font.getGlyphOrder())
    for c in HEBREW:
        if c not in hcmap:
            continue
        rec = DecomposingRecordingPen(hgs)
        hgs[hcmap[c]].draw(rec)
        pen = TTGlyphPen(None)
        rec.replay(TransformPen(Cu2QuPen(pen, max_err=1.0, reverse_direction=False), (sx, 0, 0, sy, 0, 0)))
        glyph = pen.glyph()
        name = 'watchshots.uni%04X' % c
        glyph.recalcBounds(glyf)
        glyf.glyphs[name] = glyph
        order.append(name)
        hmtx.metrics[name] = (round(hgs[hcmap[c]].width * sx), getattr(glyph, 'xMin', 0))
        for t in font['cmap'].tables:
            if t.isUnicode() and t.format in (4, 12):
                t.cmap[c] = name
    font.setGlyphOrder(order)
    glyf.glyphOrder = order
    for tag in ('hdmx', 'LTSH', 'VDMX', 'DSIG'):
        if tag in font:
            del font[tag]
    out = io.BytesIO()
    font.save(out)
    return out.getvalue(), 'em x%.3f, then width x%.3f' % (k * hupm / upm, narrow)


if __name__ == '__main__':
    sys.exit(main())
