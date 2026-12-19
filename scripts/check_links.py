"""Check both Cloudflare Pages sites offline, including cross-site fragments."""

import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.ids = set()
        self.links = []
        self.feed(path.read_text(encoding="utf-8"))
        self.close()

    def handle_starttag(self, tag, attrs):
        for key, value in attrs:
            if not value:
                continue
            if key == "id" or (tag == "a" and key == "name"):
                self.ids.add(value)
            if key in ("href", "src"):
                self.links.append((self.getpos()[0], value))


def check(public):
    for entry in (Path("website/index.html"), public / "index.html", public / "v1/index.html"):
        if not entry.is_file():
            sys.exit(f"Missing build artifact: {entry}")
    files = {}
    pages = {}
    for host, root in [("policyfs.org", Path("website")), ("docs.policyfs.org", public)]:
        for path in root.rglob("*"):
            if not path.is_file():
                continue
            route = "/" + path.relative_to(root).as_posix()
            files[host, route] = path
            if path.suffix == ".html":
                if path.name == "index.html":
                    route = route[:-len("index.html")]
                    files[host, route] = path
                else:
                    files[host, route[:-5]] = path
                pages[path] = Page(path)

    # docsroot/_redirects serves /v1/* at unversioned paths too.
    for (host, route), path in list(files.items()):
        if host == "docs.policyfs.org" and route.startswith("/v1/"):
            files.setdefault((host, route[3:]), path)

    errors = set()
    for (host, route), path in files.items():
        if path not in pages or route.endswith("/index.html"):
            continue
        base = f"https://{host}{route}"
        for line, link in pages[path].links:
            url = urlsplit(urljoin(base, link))
            if url.hostname not in ("policyfs.org", "docs.policyfs.org"):
                continue
            target = files.get((url.hostname, unquote(url.path) or "/"))
            fragment = unquote(url.fragment)
            if not target or (fragment and target in pages and fragment not in pages[target].ids):
                errors.add(f"{path}:{line}: {link}")
    if errors:
        sys.exit("\n".join(sorted(errors)))
    print(f"Checked links in {len(pages)} pages")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
