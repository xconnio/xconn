"""Check navigation and links in a clean Zensical build."""

from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit

import tomllib


def pages(nav):
    for entry in nav:
        if isinstance(entry, dict):
            yield from pages(entry.values())
        elif isinstance(entry, list):
            yield from pages(entry)
        else:
            yield entry


class Article(HTMLParser):
    """Ignore links in the site menu, header and footer."""

    def __init__(self, page):
        super().__init__()
        self.active = False
        self.ids = set()
        self.links = []
        self.feed(page.read_text(encoding="utf-8"))

    def handle_starttag(self, tag, attrs):
        if tag == "article":
            self.active = True
        attributes = dict(attrs)
        if "id" in attributes:
            self.ids.add(attributes["id"])
        if self.active and tag == "a" and attributes.get("href"):
            self.links.append(attributes["href"])

    def handle_endtag(self, tag):
        if tag == "article":
            self.active = False


project = tomllib.loads(Path("zensical.toml").read_text())["project"]
counts = Counter(pages(project["nav"]))
listed = set(counts)
# The project's exclude_docs entries are literal paths relative to docs/.
excluded = {line.strip().lstrip("/") for line in project["exclude_docs"].splitlines() if line.strip()}
files = {path.relative_to("docs").as_posix() for path in Path("docs").rglob("*.md")}
errors = {
    "Duplicate navigation entry": {path for path, count in counts.items() if count > 1},
    "Add to nav or exclude_docs": files - listed - excluded,
    "Listed in both nav and exclude_docs": listed & excluded,
    "Missing file": (listed | excluded) - files,
}
site = Path("site")
articles = {
    "/" + page.relative_to(site).as_posix().removesuffix("index.html"): Article(page)
    for page in site.rglob("index.html")
}
unlinked = set(articles) - {"/"}
broken = set()
for source, article in articles.items():
    for href in article.links:
        url = urlsplit(urljoin(source, href))
        if url.scheme or url.netloc:
            continue
        target = unquote(url.path).removesuffix("index.html")
        if target != source:
            unlinked.discard(target)
        if target in articles:
            if url.fragment and unquote(url.fragment) not in articles[target].ids:
                broken.add(f"{source} -> {href}")
        elif not (site / target.lstrip("/")).is_file():
            broken.add(f"{source} -> {href}")

errors["Broken article link"] = broken
errors["Add a link from another article"] = unlinked
for message, paths in errors.items():
    for path in sorted(paths):
        print(f"{message}: {path}")
if any(errors.values()):
    raise SystemExit(1)
