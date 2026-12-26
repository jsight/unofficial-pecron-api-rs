#!/usr/bin/env python3
"""Check that Markdown files use relative links shipped with their root."""

from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit


if len(sys.argv) > 2:
    raise SystemExit(f"usage: {Path(sys.argv[0]).name} [markdown-root]")
ROOT = Path(sys.argv[1]).resolve() if len(sys.argv) == 2 else Path(__file__).resolve().parents[1]
if not ROOT.is_dir():
    raise SystemExit(f"Markdown root is not a directory: {ROOT}")
MARKDOWN = sorted(
    path
    for path in ROOT.rglob("*.md")
    if not {".git", "target"}.intersection(path.relative_to(ROOT).parts)
)
LINK = re.compile(r"!?\[[^\]]*\]\((<[^>]+>|[^)\s]+)(?:\s+[^)]*)?\)")
missing: list[tuple[Path, str]] = []

for source in MARKDOWN:
    contents = source.read_text(encoding="utf-8")
    for raw_target in LINK.findall(contents):
        target = raw_target[1:-1] if raw_target.startswith("<") else raw_target
        parsed = urlsplit(target)
        if parsed.scheme or parsed.netloc or not parsed.path:
            continue
        path = unquote(parsed.path)
        resolved = (source.parent / path).resolve()
        if not resolved.is_relative_to(ROOT) or not resolved.exists():
            missing.append((source.relative_to(ROOT), target))

if missing:
    for source, target in missing:
        print(f"{source}: unresolved relative Markdown link: {target}", file=sys.stderr)
    raise SystemExit(1)

print(f"Checked {len(MARKDOWN)} Markdown files; all relative file links resolve.")
