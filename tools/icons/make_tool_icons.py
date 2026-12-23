"""Draws the ribbon icons for the Overture tools and the NENA button.

Original glyphs in the muted ArcGIS Pro palette used by the provider icons:
gray outlines and one accent color each. Run with Pillow installed:

    python tools/icons/make_tool_icons.py

Writes Images/<Name>16.png and <Name>32.png (light theme) and the same names
under DarkImages/ (dark theme). Shapes are drawn at 8x and scaled down.
"""
import math
import os
from PIL import Image, ImageDraw

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SS = 8  # supersampling factor

THEMES = {
    "Images": {"line": (110, 110, 110, 255), "fill": (236, 236, 236, 255),
               "blue": (52, 120, 182, 255), "green": (92, 140, 70, 255),
               "orange": (205, 120, 40, 255), "red": (190, 62, 58, 255)},
    "DarkImages": {"line": (200, 200, 200, 255), "fill": (70, 70, 70, 255),
                   "blue": (110, 175, 230, 255), "green": (140, 190, 110, 255),
                   "orange": (240, 165, 80, 255), "red": (235, 110, 100, 255)},
}


def canvas(size):
    return Image.new("RGBA", (size * SS, size * SS), (0, 0, 0, 0))


def s(v, size):
    """Map a 0..32 design coordinate to supersampled pixels for this size."""
    return v * size * SS / 32.0


def geocoder(size, c):
    im = canvas(size); d = ImageDraw.Draw(im); w = max(1, round(s(2.2, size)))
    # Map pin
    cx, top, r = s(13, size), s(3, size), s(8, size)
    d.ellipse([cx - r, top, cx + r, top + 2 * r], fill=c["blue"])
    d.polygon([(cx - r * 0.82, top + r * 1.45), (cx + r * 0.82, top + r * 1.45), (cx, s(25, size))], fill=c["blue"])
    hr = r * 0.4
    d.ellipse([cx - hr, top + r - hr, cx + hr, top + r + hr], fill=c["fill"])
    # Magnifier
    mx, my, mr = s(22, size), s(21, size), s(5.5, size)
    d.ellipse([mx - mr, my - mr, mx + mr, my + mr], fill=c["fill"], outline=c["line"], width=w)
    a = math.radians(45)
    d.line([(mx + mr * math.cos(a), my + mr * math.sin(a)), (s(30, size), s(29.5, size))], fill=c["line"], width=w + 1)
    return im


def gersify(size, c):
    im = canvas(size); d = ImageDraw.Draw(im); w = max(1, round(s(3, size)))
    # Two interlocking chain links on a diagonal
    def link(x0, y0, x1, y1, color):
        d.rounded_rectangle([x0, y0, x1, y1], radius=(y1 - y0) / 2, outline=color, width=w)
    link(s(2, size), s(10, size), s(19, size), s(20, size), c["line"])
    link(s(13, size), s(12, size), s(30, size), s(22, size), c["green"])
    return im.rotate(35, resample=Image.BICUBIC, center=(im.width / 2, im.height / 2))


def mfc(size, c):
    im = canvas(size); d = ImageDraw.Draw(im); w = max(1, round(s(1.8, size)))
    # Three stacked files (a folder of Parquet parts) ...
    for i, off in enumerate((0, 3.5, 7)):
        x0, y0 = s(3 + off, size), s(3 + off, size)
        d.rectangle([x0, y0, x0 + s(15, size), y0 + s(18, size)], fill=c["fill"], outline=c["line"], width=w)
    # ... joined by one connection plug
    px, py = s(23, size), s(22, size)
    d.rounded_rectangle([px - s(5, size), py - s(4, size), px + s(5, size), py + s(6, size)], radius=s(2, size), fill=c["orange"])
    for dx in (-2.2, 2.2):
        d.rectangle([px + s(dx - 0.9, size), py - s(8, size), px + s(dx + 0.9, size), py - s(4, size)], fill=c["orange"])
    d.rectangle([px - s(1, size), py + s(6, size), px + s(1, size), py + s(10, size)], fill=c["orange"])
    return im


def nena(size, c):
    im = canvas(size); d = ImageDraw.Draw(im); w = max(1, round(s(1.8, size)))
    # Geodatabase cylinder
    x0, x1, top, bot, eh = s(3, size), s(21, size), s(4, size), s(27, size), s(6, size)
    d.rectangle([x0, top + eh / 2, x1, bot - eh / 2], fill=c["fill"])
    d.ellipse([x0, bot - eh, x1, bot], fill=c["fill"], outline=c["line"], width=w)
    d.rectangle([x0 + w, top + eh / 2, x1 - w, bot - eh / 2], fill=c["fill"])
    d.line([(x0, top + eh / 2), (x0, bot - eh / 2)], fill=c["line"], width=w)
    d.line([(x1, top + eh / 2), (x1, bot - eh / 2)], fill=c["line"], width=w)
    d.ellipse([x0, top, x1, top + eh], fill=c["fill"], outline=c["line"], width=w)
    # Emergency telephone handset
    hx, hy = s(23, size), s(21, size)
    d.ellipse([hx - s(8, size), hy - s(8, size), hx + s(8, size), hy + s(8, size)], fill=c["red"])
    hw = max(1, round(s(2.6, size)))
    d.arc([hx - s(4.5, size), hy - s(4.5, size), hx + s(4.5, size), hy + s(4.5, size)], 120, 330, fill=c["fill"], width=hw)
    return im


def nena_build(size, c):
    im = canvas(size); d = ImageDraw.Draw(im); w = max(1, round(s(1.8, size)))
    # A county outline ...
    outline = [(3, 5), (15, 5), (15, 8), (24, 8), (24, 18), (20, 26), (8, 26), (8, 20), (3, 20)]
    points = [(s(x, size), s(y, size)) for x, y in outline]
    d.polygon(points, fill=c["fill"])
    d.line(points + [points[0]], fill=c["line"], width=w, joint="curve")
    # ... with an address point
    px, py, r = s(11.5, size), s(13, size), s(2.8, size)
    d.ellipse([px - r, py - r, px + r, py + r], fill=c["blue"])
    # Emergency telephone handset, as on the NENA geodatabase button
    hx, hy = s(23, size), s(22, size)
    d.ellipse([hx - s(8, size), hy - s(8, size), hx + s(8, size), hy + s(8, size)], fill=c["red"])
    hw = max(1, round(s(2.6, size)))
    d.arc([hx - s(4.5, size), hy - s(4.5, size), hx + s(4.5, size), hy + s(4.5, size)], 120, 330, fill=c["fill"], width=hw)
    return im


GLYPHS = {"OvertureGeocoder": geocoder, "Gersify": gersify, "CreateMfc": mfc, "NenaGdb": nena,
          "NenaBuild": nena_build}

if __name__ == "__main__":
    for folder, colors in THEMES.items():
        for name, draw in GLYPHS.items():
            for size in (16, 32):
                image = draw(size, colors).resize((size, size), Image.LANCZOS)
                path = os.path.join(ROOT, folder, f"{name}{size}.png")
                image.save(path)
                print("wrote", os.path.relpath(path, ROOT))
