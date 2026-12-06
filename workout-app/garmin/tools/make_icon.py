#!/usr/bin/env python3
"""Draw the watch launcher icon (resources/drawables/launcher_icon.png).

Same barbell as public/icons/icon.svg, on a dark disc, drawn 8x larger and
scaled down so the edges are smooth. Needs Pillow. Run from anywhere:

    python3 workout-app/garmin/tools/make_icon.py [size]

The Epix Pro (Gen 2) launcher icon is 60 x 60 px (Connect IQ device reference).
"""
import os
import sys

from PIL import Image, ImageDraw

SIZE = int(sys.argv[1]) if len(sys.argv) > 1 else 60
SS = 8  # supersampling factor
BG = "#100e0d"
INK = "#f0eeea"

# Rectangles from icon.svg in its 512 x 512 space: (x, y, w, h, rx, colour).
# The group is transformed by translate(236 256) scale(0.9) translate(-256 -256).
GROUP = [
    (40, 230, 340, 52, 8, INK),
    (60, 196, 32, 120, 8, INK),
    (110, 152, 56, 208, 12, "#4cb86a"),
    (186, 116, 64, 280, 14, "#f6d236"),
    (270, 80, 72, 352, 16, "#468de5"),
    (360, 206, 28, 100, 8, INK),
]
# Drawn after the group, without the transform: the bar running off to the right.
TAIL = (353.8, 241.6, 246.2, 28.8, 0, INK)


def main() -> None:
    big = SIZE * SS
    k = big / 512.0
    img = Image.new("RGBA", (big, big), (0, 0, 0, 0))
    art = Image.new("RGBA", (big, big), BG)
    d = ImageDraw.Draw(art)

    def rect(x, y, w, h, rx, colour, scale):
        if scale:
            x, y = 236 + 0.9 * (x - 256), 256 + 0.9 * (y - 256)
            w, h, rx = w * 0.9, h * 0.9, rx * 0.9
        box = [x * k, y * k, (x + w) * k, (y + h) * k]
        if rx:
            d.rounded_rectangle(box, radius=rx * k, fill=colour)
        else:
            d.rectangle(box, fill=colour)

    for r in GROUP:
        rect(*r, scale=True)
    rect(*TAIL, scale=False)

    # Round watch: keep only a disc.
    mask = Image.new("L", (big, big), 0)
    ImageDraw.Draw(mask).ellipse([0, 0, big - 1, big - 1], fill=255)
    img.paste(art, (0, 0), mask)

    out = img.resize((SIZE, SIZE), Image.LANCZOS)
    here = os.path.dirname(os.path.abspath(__file__))
    path = os.path.join(here, "..", "resources", "drawables", "launcher_icon.png")
    out.save(os.path.normpath(path), optimize=True)
    print("wrote", os.path.normpath(path), out.size)


if __name__ == "__main__":
    main()
