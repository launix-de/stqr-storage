#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Extract the bundled dashboard and built-in plugin messages to stdout."""
from html.parser import HTMLParser
import json
from pathlib import Path
import re

server = Path(__file__).resolve().parents[1] / "server"
dashboard = server / "dashboard"
messages = set()


class Labels(HTMLParser):
    def handle_data(self, text):
        text = text.strip()
        if text not in {"S", "A", "admin", "auth.bootstrap_admin", "ø —", "0B",
                        "+1G", "HDD", "SSD", "RAM", "/dev/mapper/…", "http://storage:7419"}:
            if any(c.isalpha() for c in text):
                messages.add(text)

    def handle_starttag(self, tag, attrs):
        for name, value in attrs:
            if name in {"aria-label", "title", "placeholder", "alt"}:
                self.handle_data(value)


Labels().feed((dashboard / "index.html").read_text(encoding="utf-8"))
for path in [*dashboard.glob("*.js"), *(server / "format-plugins").glob("*.mjs")]:
    for match in re.finditer(r'\bgettext\(("(?:[^"\\]|\\.)*")', path.read_text(encoding="utf-8")):
        messages.add(json.loads(match[1]))

# The dashboard receives these fixed status descriptions from the server.
for filename, pattern in [
    ("cluster_join.go", r'(?:fail\(.+?, |message :?= )"([A-Z][^"]+)"'),
    ("dashboard_usage.go", r'errors.New\("([A-Z][^"]+)"'),
    ("recovery.go", r'op.Detail = "([A-Z][^"]+)"'),
]:
    messages.update(re.findall(pattern, (server / filename).read_text(encoding="utf-8")))

print('msgid ""\nmsgstr ""\n"Content-Type: text/plain; charset=UTF-8\\n"\n')
for message in sorted(messages):
    print("msgid", json.dumps(message, ensure_ascii=False))
    print('msgstr ""\n')
