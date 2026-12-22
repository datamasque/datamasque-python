import datetime
import subprocess
from pathlib import Path

import pytest

from scripts import release_tools
from scripts.release_tools import (
    ReleaseError,
    is_breaking_commit,
    name_unreleased,
    set_version,
    unreleased_breaking_items,
)

RELEASE_DATE = datetime.date(2027, 1, 20)

HISTORY = """\
=======
History
=======

Unreleased
----------

Breaking changes
~~~~~~~~~~~~~~~~

* Removed ``old_method``.
  Call ``new_method`` instead.
* Renamed ``Foo.bar`` to ``Foo.baz``.

Other changes
~~~~~~~~~~~~~

* Added ``get_all_widgets``.

1.10.1 (2026-12-20)
-------------------

* An older change.
"""

EMPTY_HISTORY = """\
=======
History
=======

Unreleased
----------

1.10.1 (2026-12-20)
-------------------

* An older change.
"""


@pytest.mark.parametrize("history", [HISTORY, HISTORY.replace("\n* ", "\n- ")])
def test_unreleased_breaking_items(history: str) -> None:
    assert unreleased_breaking_items(history) == [
        "Removed ``old_method``. Call ``new_method`` instead.",
        "Renamed ``Foo.bar`` to ``Foo.baz``.",
    ]


@pytest.mark.parametrize(
    "history",
    [
        EMPTY_HISTORY,
        # Items of a released version do not count.
        HISTORY.replace("Unreleased\n----------", "3.27.1.0 (2027-01-20)\n---------------------"),
        # Nor do items outside the "Breaking changes" heading.
        HISTORY.replace("Breaking changes\n~~~~~~~~~~~~~~~~\n\n", ""),
    ],
)
def test_unreleased_breaking_items_is_empty(history: str) -> None:
    assert unreleased_breaking_items(history) == []


@pytest.mark.parametrize(
    "message",
    [
        "feat!: DM-1: remove old_method",
        "fix(runs)!: DM-1: rename the field",
        "feat: DM-1: add new_method\n\nBREAKING CHANGE: old_method is removed.",
        "feat: DM-1: add new_method\n\nBREAKING-CHANGE: old_method is removed.",
    ],
)
def test_is_breaking_commit(message: str) -> None:
    assert is_breaking_commit(message)


@pytest.mark.parametrize(
    "message",
    [
        "feat: DM-1: add new_method",
        "docs: DM-1: say what a BREAKING CHANGE: footer does",
        'Revert "feat!: DM-1: remove old_method"',
    ],
)
def test_is_not_breaking_commit(message: str) -> None:
    assert not is_breaking_commit(message)


def test_name_unreleased() -> None:
    named = name_unreleased(HISTORY, "3.27.1.0", RELEASE_DATE)

    assert named.startswith(
        "=======\nHistory\n=======\n\n"
        "Unreleased\n----------\n\n"
        "3.27.1.0 (2027-01-20)\n---------------------\n\n"
        "Breaking changes in 3.27.1.0\n~~~~~~~~~~~~~~~~~~~~~~~~~~~~\n\n"
        "* Removed ``old_method``.\n"
    )
    assert "Other changes in 3.27.1.0\n~~~~~~~~~~~~~~~~~~~~~~~~~\n\n* Added ``get_all_widgets``.\n" in named
    assert named.endswith("1.10.1 (2026-12-20)\n-------------------\n\n* An older change.\n")
    assert unreleased_breaking_items(named) == []


def test_name_unreleased_with_no_changes() -> None:
    named = name_unreleased(EMPTY_HISTORY, "3.27.1.1", RELEASE_DATE)

    assert (
        "Unreleased\n----------\n\n"
        "3.27.1.1 (2027-01-20)\n---------------------\n\n"
        "* No changes. Released to match DataMasque 3.27.1.1.\n\n"
        "1.10.1 (2026-12-20)\n"
    ) in named


def test_name_unreleased_with_headings_and_no_changes() -> None:
    history = EMPTY_HISTORY.replace(
        "Unreleased\n----------\n", "Unreleased\n----------\n\nBreaking changes\n~~~~~~~~~~~~~~~~\n"
    )

    assert name_unreleased(history, "3.27.1.1", RELEASE_DATE) == name_unreleased(
        EMPTY_HISTORY, "3.27.1.1", RELEASE_DATE
    )


@pytest.mark.parametrize("content", ["- Added ``get_all_widgets``.", "Requires server version 3.27.1.1."])
def test_name_unreleased_keeps_content_that_is_not_a_star_item(content: str) -> None:
    history = EMPTY_HISTORY.replace("Unreleased\n----------\n", f"Unreleased\n----------\n\n{content}\n")

    named = name_unreleased(history, "3.27.1.1", RELEASE_DATE)

    assert f"3.27.1.1 (2027-01-20)\n---------------------\n\n{content}\n\n1.10.1 (2026-12-20)\n" in named
    assert "No changes" not in named


def test_name_unreleased_refuses_a_client_fix_with_no_changes() -> None:
    with pytest.raises(ReleaseError, match="has no fix to release"):
        name_unreleased(EMPTY_HISTORY, "3.27.1.0.1", RELEASE_DATE)


def test_name_unreleased_needs_the_heading() -> None:
    with pytest.raises(ReleaseError, match='no "Unreleased" heading'):
        name_unreleased("=======\nHistory\n=======\n", "3.27.1.0", RELEASE_DATE)


@pytest.mark.parametrize(
    ("current", "version"),
    [
        ("1.10.1", "3.27.1.0"),
        ("3.27.1.0", "3.27.1.0.1"),
        ("3.27.1.0.1", "3.27.1.1"),
        ("3.27.1.9", "3.27.1.10"),
    ],
)
def test_set_version(current: str, version: str) -> None:
    pyproject = f'[project]\nname = "datamasque-python"\nversion = "{current}"\n\n[tool.x]\nversion = "9"\n'

    assert set_version(pyproject, version) == pyproject.replace(f'"{current}"', f'"{version}"')


@pytest.mark.parametrize(
    ("current", "version"),
    [
        ("3.27.1.0.1", "3.27.1.0.1"),
        ("3.27.1.0.1", "3.27.1.0"),
        ("3.27.1.0.1", "3.27.0.5"),
        # Equal to `pip`, which ignores trailing zeros.
        ("3.27.1", "3.27.1.0"),
    ],
)
def test_set_version_refuses_a_version_that_is_not_newer(current: str, version: str) -> None:
    with pytest.raises(ReleaseError, match="is not newer"):
        set_version(f'version = "{current}"\n', version)


def test_set_version_refuses_a_current_version_it_cannot_compare() -> None:
    with pytest.raises(ReleaseError, match="Cannot compare"):
        set_version('version = "3.27.2.0rc1"\n', "3.27.2.0")


@pytest.fixture
def release_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    """A `pyproject.toml` and a `HISTORY.rst` for `release_tools` to read and write."""
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text('[project]\nversion = "1.10.1"\n')
    history = tmp_path / "HISTORY.rst"
    history.write_text(HISTORY)
    monkeypatch.setattr(release_tools, "PYPROJECT", pyproject)
    monkeypatch.setattr(release_tools, "HISTORY", history)
    return pyproject, history


@pytest.mark.parametrize("version", ["3.27.1.0", "3.27.1.0.1", "3.27.1.0.12"])
def test_prepare(release_files: tuple[Path, Path], version: str) -> None:
    pyproject, history = release_files

    release_tools.prepare(version, RELEASE_DATE)

    assert pyproject.read_text() == f'[project]\nversion = "{version}"\n'
    assert f"{version} (2027-01-20)\n" in history.read_text()


@pytest.mark.parametrize(
    "version",
    ["3.27.1", "v3.27.1.0", "3.27.1.0.1.2", "3.27.1.0.0", "3.27.01.0", "3.27.1.0.01", "3.27.1.0.dev1", "3.27.1.0 ", ""],
)
def test_prepare_refuses_a_version_without_four_or_five_parts(release_files: tuple[Path, Path], version: str) -> None:
    pyproject, history = release_files

    with pytest.raises(ReleaseError, match="must have the four parts"):
        release_tools.prepare(version, RELEASE_DATE)

    assert pyproject.read_text() == '[project]\nversion = "1.10.1"\n'
    assert history.read_text() == HISTORY


BREAKING_COMMIT = "feat!: DM-1: remove old_method\n\nThe body.\n"
OTHER_COMMIT = "feat: DM-2: add get_all_widgets\n"
NEW_ITEM_HISTORY = HISTORY.replace("* Renamed ``Foo.bar``", "* Removed ``other_method``.\n* Renamed ``Foo.bar``")


def fake_git(monkeypatch: pytest.MonkeyPatch, commits: list[str], base_history: str) -> None:
    """Make `release_tools` see these commit messages since the merge base, and this `HISTORY.rst` at it."""

    def git(*args: str) -> str:
        if args[0] == "merge-base":
            return "abc123\n"
        if args[0] == "log":
            assert args == ("log", "--format=%B%x00", "abc123..HEAD")
            return "".join(f"{commit}\n\x00\n" for commit in commits)
        assert args == ("show", "abc123:HISTORY.rst")
        return base_history

    monkeypatch.setattr(release_tools, "_git", git)


@pytest.mark.parametrize(
    ("commits", "base_history"),
    [
        # No breaking commit.
        ([OTHER_COMMIT], HISTORY),
        ([], HISTORY),
        # A breaking commit, and an item that the base does not have.
        ([OTHER_COMMIT, BREAKING_COMMIT], EMPTY_HISTORY),
        ([BREAKING_COMMIT], HISTORY),
    ],
)
def test_check_breaking_passes(
    release_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, commits: list[str], base_history: str
) -> None:
    release_files[1].write_text(NEW_ITEM_HISTORY)
    fake_git(monkeypatch, commits, base_history)

    release_tools.check_breaking("origin/main")


@pytest.mark.parametrize(
    ("history", "base_history"),
    [
        # The items were under "Breaking changes" before the branch.
        (HISTORY, HISTORY),
        # An item was removed, and none was added.
        (HISTORY, NEW_ITEM_HISTORY),
        (EMPTY_HISTORY, EMPTY_HISTORY),
        # An item that the base has was given other words, and none was added.
        (NEW_ITEM_HISTORY, NEW_ITEM_HISTORY.replace("* Removed ``other_method``.", "* Removed ``other``.")),
        # The new item is not under "Breaking changes".
        (HISTORY.replace("* Added ``get_all_widgets``.", "* Added ``get_all_widgets``.\n* Removed ``x``."), HISTORY),
    ],
)
def test_check_breaking_fails_without_a_new_item(
    release_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, history: str, base_history: str
) -> None:
    release_files[1].write_text(history)
    fake_git(monkeypatch, [OTHER_COMMIT, BREAKING_COMMIT], base_history)

    with pytest.raises(ReleaseError, match='"feat!: DM-1: remove old_method"$'):
        release_tools.check_breaking("origin/main")


def test_main_reports_a_failure_to_github(
    release_files: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake_git(monkeypatch, [BREAKING_COMMIT], HISTORY)
    monkeypatch.setenv("GITHUB_ACTIONS", "true")

    assert release_tools.main(["check-breaking", "origin/main"]) == 1
    assert capsys.readouterr().out.startswith("::error::These commits are breaking")


def test_main_passes(release_files: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    fake_git(monkeypatch, [OTHER_COMMIT], HISTORY)

    assert release_tools.main(["check-breaking", "origin/main"]) == 0


def test_main_prepares_a_release(release_files: tuple[Path, Path]) -> None:
    pyproject, history = release_files

    assert release_tools.main(["prepare", "3.27.1.0"]) == 0
    assert pyproject.read_text() == '[project]\nversion = "3.27.1.0"\n'
    assert f"3.27.1.0 ({datetime.date.today().isoformat()})\n" in history.read_text()


def test_main_reports_a_refused_version(
    release_files: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)

    assert release_tools.main(["prepare", "3.27.1"]) == 1
    assert capsys.readouterr().out.startswith('error: Version "3.27.1" must have the four parts')


def test_check_breaking_in_a_repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def git(*args: str) -> None:
        identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", *identity, *args], cwd=tmp_path, check=True, capture_output=True)

    history = tmp_path / "HISTORY.rst"
    monkeypatch.setattr(release_tools, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(release_tools, "HISTORY", history)

    git("init", "--initial-branch=main")
    history.write_text(HISTORY)
    git("add", "HISTORY.rst")
    git("commit", "-m", BREAKING_COMMIT)
    git("switch", "-c", "feature")
    git("commit", "--allow-empty", "-m", OTHER_COMMIT)
    # The breaking commit on `main` is before the branch, so it does not count.
    release_tools.check_breaking("main")

    git("commit", "--allow-empty", "-m", "fix(runs)!: DM-3: rename the field\n\nThe body.")
    git("commit", "--allow-empty", "-m", OTHER_COMMIT)
    with pytest.raises(ReleaseError, match=r'"fix\(runs\)!: DM-3: rename the field"$'):
        release_tools.check_breaking("main")

    history.write_text(NEW_ITEM_HISTORY)
    release_tools.check_breaking("main")
