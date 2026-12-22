"""
Release tooling for `datamasque-python`, used by the GitHub workflows.

`prepare` sets the package version and names the "Unreleased" entry of `HISTORY.rst`.
`check-breaking` fails when a branch has a breaking commit
but adds no item under "Breaking changes" in `HISTORY.rst`.
"""

import argparse
import datetime
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Optional

REPO_ROOT = Path(__file__).resolve().parent.parent
PYPROJECT = REPO_ROOT / "pyproject.toml"
HISTORY = REPO_ROOT / "HISTORY.rst"

UNRELEASED = "Unreleased"
BREAKING_CHANGES = "Breaking changes"
OTHER_CHANGES = "Other changes"

# The four parts of a DataMasque version,
# and a fifth for a fix to the client between DataMasque releases.
# The fifth part is never 0, because `3.27.1.0.0` and `3.27.1.0` are the same version to `pip`.
# No part has a leading zero, for the same reason.
RELEASE_VERSION_RE = re.compile(r"(0|[1-9]\d*)(\.(0|[1-9]\d*)){3}(\.[1-9]\d*)?")
PYPROJECT_VERSION_RE = re.compile(r'^version\s*=\s*"(.*)"', re.M)
# `feat!:` or `fix(scope)!:` at the start of the commit subject.
BREAKING_SUBJECT_RE = re.compile(r"^\w+(\([^)]*\))?!:")
BREAKING_FOOTER_RE = re.compile(r"^BREAKING[ -]CHANGE:", re.M)


class ReleaseError(Exception):
    """A release step cannot continue."""


def _is_heading(lines: list[str], index: int, underline_char: str) -> bool:
    """Whether `lines[index]` is a title underlined with `underline_char`."""
    if index + 1 >= len(lines):
        return False
    title, underline = lines[index], lines[index + 1]
    return bool(title.strip()) and len(underline) >= len(title) and set(underline) == {underline_char}


def _section(
    lines: list[str],
    title: str,
    underline_char: str,
    start: int = 0,
    end: Optional[int] = None,
) -> Optional[tuple[int, int]]:
    """
    Find the section called `title` between `start` and `end`.

    Returns the index of its title and the index after its last line,
    which is the next heading with the same underline, or `end`.
    """
    end = len(lines) if end is None else end
    headings = [index for index in range(start, end) if _is_heading(lines, index, underline_char)]
    for position, index in enumerate(headings):
        if lines[index] == title:
            following = headings[position + 1 :]
            return index, following[0] if following else end
    return None


def _items(lines: list[str]) -> list[str]:
    """The bullet items in `lines`, each joined into one line."""
    items: list[str] = []
    for line in lines:
        if line.startswith(("* ", "- ")):
            items.append(line[2:].strip())
        elif items and line.startswith("  ") and line.strip():
            items[-1] += " " + line.strip()
    return items


def _has_content(lines: list[str]) -> bool:
    """Whether `lines` have anything but blank lines and `~` headings."""
    for index, line in enumerate(lines):
        is_underline = index > 0 and _is_heading(lines, index - 1, "~")
        if line.strip() and not is_underline and not _is_heading(lines, index, "~"):
            return True
    return False


def unreleased_breaking_items(history: str) -> list[str]:
    """The items under "Breaking changes" in the "Unreleased" entry of `history`."""
    lines = history.splitlines()
    unreleased = _section(lines, UNRELEASED, "-")
    if unreleased is None:
        return []
    breaking = _section(lines, BREAKING_CHANGES, "~", unreleased[0] + 2, unreleased[1])
    if breaking is None:
        return []
    return _items(lines[breaking[0] + 2 : breaking[1]])


def is_breaking_commit(message: str) -> bool:
    """Whether a commit message marks a breaking change, by `!` or a `BREAKING CHANGE:` footer."""
    return bool(BREAKING_SUBJECT_RE.match(message) or BREAKING_FOOTER_RE.search(message))


def _parts(version: str) -> tuple[int, ...]:
    """
    The parts of `version` as numbers, for comparison.

    Trailing zeros are dropped, because `3.27.1` and `3.27.1.0` are the same version to `pip`.
    """
    parts = [int(part) for part in version.split(".")]
    while parts and parts[-1] == 0:
        parts.pop()
    return tuple(parts)


def is_client_fix(version: str) -> bool:
    """Whether `version` has a fifth part, which marks a fix to the client between DataMasque releases."""
    return len(version.split(".")) == 5


def set_version(pyproject: str, version: str) -> str:
    """Return `pyproject` with the package version set to `version`, which must be newer."""
    match = PYPROJECT_VERSION_RE.search(pyproject)
    if match is None:
        raise ReleaseError("pyproject.toml has no version line.")
    current = match.group(1)
    if not re.fullmatch(r"\d+(\.\d+)*", current):
        raise ReleaseError(f'Cannot compare "{version}" with the current version, "{current}".')
    if _parts(version) <= _parts(current):
        raise ReleaseError(f'Version "{version}" is not newer than the current version, "{current}".')
    return pyproject[: match.start(1)] + version + pyproject[match.end(1) :]


def name_unreleased(history: str, version: str, date: datetime.date) -> str:
    """
    Return `history` with the "Unreleased" entry named `version`, and a new, empty "Unreleased" entry above it.

    The "Breaking changes" and "Other changes" headings of the entry get the version too,
    so that each has its own link.
    """
    lines = history.splitlines()
    unreleased = _section(lines, UNRELEASED, "-")
    if unreleased is None:
        raise ReleaseError(f'HISTORY.rst has no "{UNRELEASED}" heading.')
    start, end = unreleased
    body = lines[start + 2 : end]

    if not _has_content(body):
        if is_client_fix(version):
            raise ReleaseError(
                f'The "{UNRELEASED}" entry of HISTORY.rst is empty, so "{version}" has no fix to release.'
            )
        body = ["", f"* No changes. Released to match DataMasque {version}.", ""]

    for index in range(len(body) - 1):
        if body[index] in (BREAKING_CHANGES, OTHER_CHANGES) and _is_heading(body, index, "~"):
            body[index] = f"{body[index]} in {version}"
            body[index + 1] = "~" * len(body[index])

    heading = f"{version} ({date.isoformat()})"
    named = [UNRELEASED, "-" * len(UNRELEASED), "", heading, "-" * len(heading)]
    return "\n".join(lines[:start] + named + body + lines[end:]) + "\n"


def prepare(version: str, date: datetime.date) -> None:
    """Set the version in `pyproject.toml` and name the "Unreleased" entry of `HISTORY.rst`."""
    if not RELEASE_VERSION_RE.fullmatch(version):
        raise ReleaseError(
            f'Version "{version}" must have the four parts of a DataMasque version, such as 3.27.1.0, '
            "or a fifth for a fix to the client, such as 3.27.1.0.1."
        )
    pyproject = set_version(PYPROJECT.read_text(), version)
    history = name_unreleased(HISTORY.read_text(), version, date)
    PYPROJECT.write_text(pyproject)
    HISTORY.write_text(history)


def _git(*args: str) -> str:
    result = subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        raise ReleaseError(f"`git {' '.join(args)}` failed: {result.stderr.strip()}")
    return result.stdout


def check_breaking(base: str) -> None:
    """Fail when a commit since `base` is breaking and `HISTORY.rst` gained no "Breaking changes" item."""
    merge_base = _git("merge-base", base, "HEAD").strip()
    messages = [message.strip() for message in _git("log", "--format=%B%x00", f"{merge_base}..HEAD").split("\x00")]
    breaking = [message.splitlines()[0] for message in messages if message and is_breaking_commit(message)]
    if not breaking:
        print("No breaking commits.")
        return

    before = unreleased_breaking_items(_git("show", f"{merge_base}:{HISTORY.name}"))
    after = unreleased_breaking_items(HISTORY.read_text())
    # More items, and not only different ones: a change to the text of an existing item adds no item.
    if len(after) > len(before) and set(after) - set(before):
        print(f'Breaking commits found, and {HISTORY.name} has a new item under "{BREAKING_CHANGES}".')
        return

    raise ReleaseError(
        f'These commits are breaking, but {HISTORY.name} has no new item under "{BREAKING_CHANGES}" '
        f'in its "{UNRELEASED}" entry: ' + "; ".join(f'"{subject}"' for subject in breaking)
    )


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare_parser = commands.add_parser("prepare", help="set the version and name the Unreleased changelog entry")
    prepare_parser.add_argument(
        "version", help="the DataMasque version, such as 3.27.1.0, or 3.27.1.0.1 for a fix to the client"
    )
    check_parser = commands.add_parser("check-breaking", help="check that a breaking commit has a changelog item")
    check_parser.add_argument("base", help="the ref that the branch will merge into, such as origin/main")
    args = parser.parse_args(argv)

    try:
        if args.command == "prepare":
            prepare(args.version, datetime.date.today())
        else:
            check_breaking(args.base)
    except ReleaseError as error:
        prefix = "::error::" if os.environ.get("GITHUB_ACTIONS") else "error: "
        print(f"{prefix}{error}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
