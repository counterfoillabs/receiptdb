#!/usr/bin/env python3
"""Render receiptdb.ai's images from their SVG sources (site/README.md, "Link previews"): `og.png`, the link preview
(1200x630), from `site/images/receiptdb-og.svg`, and `favicon.ico` (16, 32 and 48 px) from `site/receiptdb/favicon.svg`.
Headless Chromium through Playwright, so the SVG's text is set in the site's own fonts; Pillow writes the PNG with a
palette (the checker's 100 KB budget) and the ICO. Usage: `make site-images` (the dev environment's Playwright)."""

import base64
import io
from pathlib import Path

from PIL import Image
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent
OG_SVG, OG = ROOT / "site/images/receiptdb-og.svg", ROOT / "site/receiptdb/og.png"
ICON_SVG, ICO = ROOT / "site/receiptdb/favicon.svg", ROOT / "site/receiptdb/favicon.ico"


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1200, "height": 630})
        page.goto(OG_SVG.as_uri())
        page.evaluate("document.fonts.ready")
        assert page.evaluate("document.fonts.check('600 108px Geist')"), "Geist didn't load"
        og = Image.open(io.BytesIO(page.screenshot(type="png"))).convert("RGB")
        og.quantize(colors=128, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE).save(OG, optimize=True)
        icon = browser.new_page(viewport={"width": 256, "height": 256}, color_scheme="light")
        icon.set_content(f'<body style="margin:0;background:transparent"><img src="data:image/svg+xml;base64,'
                         f'{base64.b64encode(ICON_SVG.read_bytes()).decode()}" width="256" height="256"></body>')
        big = Image.open(io.BytesIO(icon.screenshot(type="png", omit_background=True))).convert("RGBA")
        big.save(ICO, format="ICO", sizes=[(16, 16), (32, 32), (48, 48)])
        browser.close()
    for f in (OG, ICO):
        print(f"{f.relative_to(ROOT)}: {f.stat().st_size} bytes")


if __name__ == "__main__":
    main()
