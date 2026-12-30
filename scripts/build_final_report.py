"""Compile the editable French HTML report using existing Edge; no Spark/Docker.

Checks pagination, image loading, local links, layout bounds and bound facts
before writing the PDF. Existing individual reports and evidence stay untouched.
Host requirements: playwright and pypdf (see docs/verification-finale.md).
"""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from urllib.parse import unquote, urlparse

from playwright.sync_api import sync_playwright
from pypdf import PdfReader, PdfWriter
from pypdf.generic import NameObject, TextStringObject

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "docs/rapport-final.html"
PDF = ROOT / "docs/rapport-final.pdf"
FACTS = {
    "part2": "notebooks/results/part2.json",
    "part3": "notebooks/results/part3.json",
    "part4": "notebooks/results/part4.json",
    "part5": "notebooks/results/part5/validation.json",
    "phase4": "notebooks/results/phase4/recovery-a/phase4-summary.json",
    "recovery": "notebooks/results/phase4/recovery-a/validation.json",
    "persistence": "notebooks/results/phase4/recovery-a/persistence.json",
    "sliding": "notebooks/results/phase4/recovery-a/sliding-rows.json",
    "sessions": "notebooks/results/phase4/recovery-a/sessions-rows.json",
}


def resolve_fact(data, path):
    current = data
    for segment in path.split("."):
        current = current[int(segment)] if isinstance(current, list) else current[segment]
    return current


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previews", action="store_true", help="also save page PNGs of the print layout")
    args = parser.parse_args()
    result = {"status": "RUNNING", "source": SOURCE.relative_to(ROOT).as_posix()}
    out = ROOT / "docs/final"
    out.mkdir(exist_ok=True)
    facts = {name: json.loads((ROOT / path).read_text(encoding="utf-8")) for name, path in FACTS.items()}
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 794, "height": 1123}, device_scale_factor=1.5)
        page.emulate_media(media="print")
        page.goto(SOURCE.as_uri(), wait_until="networkidle")
        page.evaluate("document.fonts.ready")
        images = page.locator("img").evaluate_all("els => els.map(e => ({src:e.getAttribute('src'),ok:e.complete&&e.naturalWidth>0}))")
        assert images and all(i["ok"] for i in images), images
        layouts = page.locator(".page").evaluate_all("""els => els.map((e,i) => {
            const c=e.querySelector('.content'), r=c.getBoundingClientRect();
            const overflow=[...c.children].filter(n=>n.getBoundingClientRect().bottom>r.bottom+1)
                .map(n=>({tag:n.tagName,text:n.textContent.slice(0,100),bottom:n.getBoundingClientRect().bottom-r.bottom}));
            return {page:i+1,height:c.clientHeight,scroll:c.scrollHeight,overflow};
        })""")
        assert len(layouts) == 10, layouts
        assert all(not p["overflow"] and p["scroll"] <= p["height"] + 1 for p in layouts), layouts
        checked = []
        for item in page.locator("[data-fact]").evaluate_all("els=>els.map(e=>({fact:e.dataset.fact,text:e.textContent}))"):
            source, field = item["fact"].split(".", 1)
            actual = Decimal(item["text"].replace(" ", "").replace("\u00a0", "").replace(",", "."))
            expected = Decimal(str(resolve_fact(facts[source], field)))
            assert actual == expected, (item, actual, expected)
            checked.append(item)
        links = page.locator("a[href]").evaluate_all("els=>els.map(e=>e.getAttribute('href'))")
        link_map = page.locator("a[href]").evaluate_all("els=>Object.fromEntries(els.map(e=>[e.href,e.getAttribute('href')]))")
        for href in links:
            parsed = urlparse(href)
            if parsed.scheme:
                continue
            dest = (SOURCE.parent / unquote(parsed.path)).resolve() if parsed.path else SOURCE
            assert dest.exists(), (href, dest)
        if args.previews:
            preview = out / "previews"
            preview.mkdir(exist_ok=True)
            for index, node in enumerate(page.locator(".page").all(), 1):
                node.screenshot(path=str(preview / f"page-{index:02d}.png"))
        page.pdf(path=str(PDF), prefer_css_page_size=True, print_background=True,
                 display_header_footer=False, tagged=True)
        browser.close()
    # Chromium expands local links to developer-machine file:// paths. Keep
    # document-relative URIs instead, so the PDF travels with the repository.
    writer = PdfWriter(clone_from=PDF)
    relative_links = 0
    for pdf_page in writer.pages:
        for ref in pdf_page.get("/Annots", []):
            action = ref.get_object().get("/A", {})
            uri = action.get("/URI", "")
            if uri.startswith("file:"):
                assert uri in link_map, uri
                action[NameObject("/URI")] = TextStringObject(link_map[uri])
                relative_links += 1
    writer.add_metadata({"/Title": "FastFood.ma — Rapport final — Jalons 1 et 2",
                         "/Author": "Massine AMAKHTARI et Amine MOUSSAID"})
    temporary_pdf = PDF.with_suffix(".building.pdf")
    with temporary_pdf.open("wb") as handle:
        writer.write(handle)
    writer.close()
    temporary_pdf.replace(PDF)
    pdf = PdfReader(PDF)
    assert len(pdf.pages) == 10, len(pdf.pages)
    assert all(len(p.extract_text()) > 350 for p in pdf.pages)
    result.update(status="PASS", pages=len(pdf.pages), paper="A4", cover_included=True,
                  images=len(images), checked_facts=len(checked), checked_local_links=sum(not urlparse(h).scheme for h in links),
                  portable_relative_pdf_annotations=relative_links,
                  layout=layouts, pdf_sha256=hashlib.sha256(PDF.read_bytes()).hexdigest(),
                  source_sha256=hashlib.sha256(SOURCE.read_bytes()).hexdigest(),
                  source_results={path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest() for path in FACTS.values()})
    (out / "pdf-checks.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps({k:v for k,v in result.items() if k not in {"layout", "source_results"}}, indent=2))


if __name__ == "__main__":
    main()
