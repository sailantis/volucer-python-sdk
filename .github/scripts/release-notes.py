#!/usr/bin/env python3
"""Write the changelog section for a release tag to stdout.

Used by `.github/workflows/release.yml` to build the GitHub Release body, so the
release page and the changelog cannot disagree.

**A missing section is an error, not an empty body.** That is the whole point of
this script rather than an inline `sed`: 0.3.0 was tagged and published while its
changelog entry was still sitting under `## [Unreleased]`, so the release notes
would have described nothing. A tag with no section means the changelog drifted,
and the honest response is to fail before announcing it.

Usage::

    python3 .github/scripts/release-notes.py v0.4.0 [CHANGELOG.md] > notes.md
"""

from __future__ import annotations

import io
import re
import sys


def section(text: str, version: str) -> str:
    """The body of `## [version]`, without the heading itself."""
    pattern = re.compile(
        r"^## \[" + re.escape(version) + r"\][^\n]*\n\n(.*?)(?=^## \[|\Z)",
        re.S | re.M,
    )
    match = pattern.search(text)
    return "" if match is None else match.group(1).strip()


def inline_references(body: str, text: str) -> str:
    """Turn `[text][ref]` into `[text](url)` using the file's link definitions.

    GitHub renders a reference link in a release body only when its definition
    travels with it, and the definitions live at the bottom of the changelog
    rather than in the section being quoted.
    """
    definitions = dict(re.findall(r"^\[([^\]]+)\]: (\S+)$", text, re.M))
    return re.sub(
        r"\[([^\]]+)\]\[([^\]]*)\]",
        lambda m: "[%s](%s)" % (m.group(1), definitions.get(m.group(2) or m.group(1), "")),
        body,
    )


def main(argv: list[str]) -> int:
    if not 2 <= len(argv) <= 3:
        print("usage: release-notes.py <tag> [CHANGELOG.md]", file=sys.stderr)
        return 2

    version = argv[1].lstrip("v")
    path = argv[2] if len(argv) == 3 else "CHANGELOG.md"

    text = io.open(path, encoding="utf-8").read().replace("\r\n", "\n")
    body = section(text, version)
    if not body:
        print(
            f"CHANGELOG.md has no '## [{version}]' section. The tag does not describe "
            "a documented release, so there is nothing to announce; add the section "
            "(or fix the tag's version) and re-run.",
            file=sys.stderr,
        )
        return 1

    print(inline_references(body, text))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
