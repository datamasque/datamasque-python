=========
Releasing
=========

For DataMasque staff / maintainers of this project.
Covers what the version number means, production releases to PyPI, dev releases to TestPyPI,
and how downstream projects pin ``datamasque-python``.

What the version number means
=============================

From ``3.27.1.0``, a release of ``datamasque-python`` has the version number of the DataMasque release it supports.

- ``datamasque-python`` ``A.B.C.D`` supports DataMasque ``A.B.C.D`` only.
  Client ``3.27.1.0`` does not support DataMasque ``3.27.1.1`` or ``3.27.2.0``.
- The version has the four parts of a DataMasque release tag.
- Every DataMasque release gets a release of ``datamasque-python``, patches included, even when the client has not changed.
  So the rule for a user is always "install the version of your DataMasque".
- A fix to the client between DataMasque releases adds a fifth part: ``3.27.1.0.1``.
  The fourth part is never used for this, because DataMasque's own patch needs that number.
  The versions sort in order: ``3.27.1.0`` < ``3.27.1.0.1`` < ``3.27.1.1``.

Versions ``1.x`` and earlier had their own numbers,
and a ``HISTORY.rst`` entry gave the server version that a release required when it needed a newer one.

Pull requests do not set the version
====================================

A feature or fix PR does not know which release it will be part of.
Do not change the version in ``pyproject.toml`` or ``uv.lock`` in a PR.
The release pull request sets both (see `Releasing to PyPI`_).

``datamasque.client.__version__`` and ``docs/conf.py`` read the installed package metadata,
so they need no change at any time.

A change that merges ahead of the DataMasque release is not on PyPI until that release.
A downstream project that needs it earlier uses a dev build (see `Releasing a dev build to TestPyPI`_).

Updating the changelog
======================

Do this as part of your PR.

Add your changes to the "Unreleased" entry at the top of ``HISTORY.rst``.
Use short summaries of additions and changes, written with past tense and worded for a customer consumer of this library.
Do not give the entry a version number or a date; the release names it.
For example::

       Unreleased
       ----------

       * Added ``get_all_widgets`` API.
       * Fixed issue where ``list_frobs`` would incorrectly raise a ``ValueError`` when using the filtering options.

Breaking changes
----------------

A customer who upgrades DataMasque upgrades the client too,
so ``HISTORY.rst`` must show every breaking change before they upgrade.
Put a change that breaks existing code under a "Breaking changes" heading, which opens the entry,
and say what to change in the customer's code, from the old form to the new one.
The other items then go under "Other changes"::

       Unreleased
       ----------

       Breaking changes
       ~~~~~~~~~~~~~~~~

       * Renamed ``list_frobs`` to ``list_all_frobs``.
         Change ``client.list_frobs()`` to ``client.list_all_frobs()``.

       Other changes
       ~~~~~~~~~~~~~

       * Added ``get_all_widgets`` API.

Mark the commit with ``!`` after its type (``feat!:``, ``fix!:``) or with a ``BREAKING CHANGE:`` footer.
The "Breaking changes" job in CI fails a PR that has such a commit
unless the PR adds an item under the "Breaking changes" heading of the "Unreleased" entry.
A change to the words of an item that is already there does not count.
The job reads the commit messages of the PR, not its title.

At release, the two headings get the version, for example "Breaking changes in 3.27.1.0",
so that the DataMasque release notes can link to them.

Releasing to PyPI
=================

``datamasque-python`` is released as part of each DataMasque release, with the same version number.
The release cycle in ``release-testing``, the internal project that tests and releases DataMasque, does the first step when the final build of the DataMasque release is made,
and the third when the person who runs the cycle signs the release off.
Steps 2 and 4 are always done by a person.
A person does every step for a fix to the client between DataMasque releases, which has a five-part version.
For a release from a maintenance branch (see `Releasing from a maintenance branch`_),
a person starts the first step, and the release cycle still does the third.

1. Go to *Actions* → *Prepare release* → **Run workflow**, and fill in the inputs:

   - **version** — the DataMasque version, for example ``3.27.1.0``,
     or a five-part version such as ``3.27.1.0.1`` for a fix to the client.
   - **base** — the branch to release from.
     Leave it as ``main``, except when `Releasing from a maintenance branch`_.

   The workflow pushes a ``release/<version>`` branch with one commit, and opens a pull request against **base**.
   The commit sets the version in ``pyproject.toml`` and ``uv.lock``,
   names the "Unreleased" entry of ``HISTORY.rst`` with the version and today's date,
   and adds a new, empty "Unreleased" entry above it.
   If "Unreleased" is empty, the named entry of a four-part version says that the release has no changes,
   and a five-part version is refused, because there is no fix to release.

   The version must be newer than the one in ``pyproject.toml``.
   Run the workflow again for the same version to take in a later change to **base**:
   it replaces the commit of the ``release/<version>`` branch, and the open pull request shows the new one.
   The new commit needs its own CI run and approval.

2. Get the pull request approved, with green CI.
   Nothing is published yet.
   Do not merge before the DataMasque release is signed off, because a PyPI version number cannot be reused.

   A change that merges to the base branch after the release pull request was opened is not in the release branch,
   so its CI run and its approval do not cover that change.
   So do not merge a change that is not for this release while the release pull request is open.
   The release cycle fails the check of a release pull request whose base branch has a commit that the release branch lacks,
   and does not merge it.
   If a change for this release merges, run *Prepare release* again for the same version,
   which puts the change's ``HISTORY.rst`` items into the entry of the version.
   Or merge the base branch into the release branch,
   and move the change's ``HISTORY.rst`` items from "Unreleased" to the entry of the version by hand:
   a breaking item under "Breaking changes in <version>", and the others under "Other changes in <version>" if the entry has that heading.
   Delete the "No changes" item if the entry has one, and keep the format that `Breaking changes`_ shows.
   If a change that is not for this release has merged, revert it on the base branch,
   bring the release branch up to date in one of those two ways, and merge the change again after the release.
3. Merge the pull request, with a merge commit.
   ``tag-release.yml`` tags the merge commit ``v<version>``, and the tag starts ``release.yml``.
   It refuses to tag when the merge commit differs from the release branch,
   which means that the base branch had a change that the release branch did not.
   Nothing is published in that case, and the base branch has the version and a change that the release did not cover.
   Put the base branch right by a pull request:
   revert the change if it is not for this release,
   or move its ``HISTORY.rst`` items into the entry of the version, as step 2 says.
   When that pull request has merged with green CI,
   tag its merge commit by hand to release it: ``git push origin <merge commit>:refs/tags/v<version>``.
4. The admins of the repo will get an automated email asking them to approve the deployment.
   They can do this by visiting the Workflows page or by clicking the link in the email.
5. Once approved, the build will appear on PyPI very quickly (around 1 minute).
   You can verify that the release appears at https://pypi.org/project/datamasque-python/,
   and Read the Docs has built the new tag
   at https://datamasque-python.readthedocs.io/.
6. The GitHub Release is created automatically once the PyPI publish succeeds.
   ``release.yml`` runs a ``github-release`` job that creates the release for the tag,
   attaches the built distributions, and links to ``HISTORY.rst`` at that tag for the changelog.
   Nothing to do by hand; just confirm it appears under **Releases** on the repository home page.

``datamasque-cli`` pins the client of its own version,
so ``datamasque-python`` must be on PyPI before the ``datamasque-cli`` release of the same version is merged.

Do not push a ``v*`` tag by hand, except as step 3 says.
``release.yml`` fails the build if the tag and the ``pyproject.toml`` version disagree.

Releasing from a maintenance branch
-----------------------------------

Everything on ``main`` goes into the next release from ``main``, under that release's version.
So ``main`` cannot release a version when it holds a change for a later DataMasque release:

- a fix to the client (``3.27.1.0.1``), when ``main`` has a change that needs DataMasque 3.27.2.0.
  Release the fix from ``main`` only when the "Unreleased" entry on ``main`` has nothing but that fix;
- a patch to an older DataMasque release, for example ``3.27.1.1`` after ``3.27.2.0``.

No maintenance branch is kept for a release.
Make one from the release tag when one of these cases happens.

1. Make a branch from the tag of the release to fix: ``git push origin v3.27.1.0:refs/heads/maintenance/3.27.1``.
   Name it ``maintenance/<something>``, because ``ci.yml`` runs for pull requests against ``main`` and ``maintenance/**`` only.
2. Merge the changes for the release into that branch, by pull request.
   A fix that ``main`` needs too is merged to ``main`` as well.
3. Run *Prepare release* with the maintenance branch as **base**, and release as above.
   When the release is part of a DataMasque release cycle,
   start the workflow with "Open pull request" on the cycle's page in the release dashboard, and give the maintenance branch there.
   The cycle then follows the pull request and merges it at sign-off.
4. Copy the released entry into ``HISTORY.rst`` on ``main``, in version order, by a pull request.
   The history that customers read is built from ``main``.

The release app
---------------

``prepare-release.yml`` and ``tag-release.yml`` act as a GitHub App,
because a pull request or a tag made with the default ``GITHUB_TOKEN`` starts no workflow:
CI would not run on the release pull request, and ``release.yml`` would not run for the tag.
The app needs read and write access to **Contents** and **Pull requests** in this repository.
Its ID is in the repository variable ``RELEASE_APP_ID``,
and its private key is in the repository secret ``RELEASE_APP_PRIVATE_KEY``.

Releasing a dev build to TestPyPI
=================================

Use this to let a downstream project try an unreleased change.
It builds from any ref and never touches PyPI.

1. Push the branch you want to publish.
   Nothing needs to be merged first.
2. Go to *Actions* → *Release (TestPyPI)* → **Run workflow**.
3. Fill in the inputs:

   - **ref** — the branch to build from.
   - **dev_version** — the version to publish, for example ``3.27.2.0.dev1``.
     Use the version of the DataMasque release that the change will be part of.
     For a fix to the client between DataMasque releases, use its five-part version, such as ``3.27.1.0.1.dev1``.

   Use a ``.devN`` suffix.
   The input is validated, so a plain release version like ``3.27.2.0`` is rejected.

   **Note:** Version numbers cannot be reused. Ensure you increment the suffix each time.

4. No approval is needed — unlike a PyPI release, the build publishes as soon as it passes.
5. Verify at https://test.pypi.org/project/datamasque-python/.

**Note:** Do **not** create a git tag or a GitHub Release for a TestPyPI build.

Pointing a project at a release
===============================

Three ways to depend on ``datamasque-python``, depending on what you need.

A released version on PyPI
--------------------------

The usual case.
Pin the version of the DataMasque that the project runs against.
In the consuming project's ``pyproject.toml``::

    dependencies = [
        "datamasque-python==3.27.1.0.*",
    ]

``==3.27.1.0.*`` accepts ``3.27.1.0`` and the fixes to that client (``3.27.1.0.1``),
and does not accept the client of another DataMasque release (``3.27.1.1``, ``3.27.2.0``).
Pin exactly (``==3.27.1.0``) when you want every upgrade, a client fix included, to be a deliberate, reviewed change.

Do not use a range across DataMasque versions, such as ``>=3.27.1.0`` or ``<4``:
a release supports its own DataMasque version only,
and the first part of the version does not mark a breaking change.
The exception is a project that runs one client against many DataMasque builds, such as a test harness.
It cannot pin one DataMasque release, so it uses a range.
An unpinned ``"datamasque-python"`` means "whatever is newest at the moment this resolves",
which is the client of the newest DataMasque release, not of the one the project runs against.

A project that still has a ``1.x`` pin, such as ``<2`` or ``~=1.10``, stays on ``1.x`` and gets no error.
Change the pin when the project moves to DataMasque 3.27.1.0 or later,
and read the ``HISTORY.rst`` entries between the two versions.
The ``1.x`` entries have no "Breaking changes" headings, so read each of them in full.

A dev build on TestPyPI
-----------------------

TestPyPI is a separate index, so it must be declared as well as pinned.
Pin the exact dev version — TestPyPI content is disposable.

**Note:** Always replace a TestPyPI pin with a real PyPI version before merging the consuming project —
TestPyPI is not a durable index,
and the downstream project should always use a "proper" (normal PyPI) version of ``datamasque-python`` once merged.

With ``uv``::

    [project]
    dependencies = [
        "datamasque-python==3.27.2.0.dev1",
    ]

    [[tool.uv.index]]
    name = "testpypi"
    url = "https://test.pypi.org/simple/"
    explicit = true

    [tool.uv.sources]
    datamasque-python = { index = "testpypi" }

**Note:** Be sure to include the ``explicit = true``:
without it, ``uv`` will resolve *every* dependency against TestPyPI, which mirrors PyPI only partially.

With Poetry::

    [[tool.poetry.source]]
    name = "testpypi"
    url = "https://test.pypi.org/simple/"
    priority = "explicit"

    [tool.poetry.dependencies]
    datamasque-python = { version = "3.27.2.0.dev1", source = "testpypi" }

Ad hoc, without editing anything::

    pip install \
        --index-url https://test.pypi.org/simple/ \
        --extra-index-url https://pypi.org/simple/ \
        datamasque-python==3.27.2.0.dev1


A branch or commit on GitHub
----------------------------

For testing an unmerged change without publishing anything at all.
Prefer a commit SHA over a branch name — a branch ref can change under you, and a lockfile pinned to one is not reproducible.

A build from a branch or commit has the version of the last release, because pull requests do not set the version.
So do not give the next version in the dependency (``datamasque-python==3.27.2.0.*``) with a git source:
the version of the build does not match it.

**Note:** Always replace a git pin with a PyPI version before merging the consuming project,
for the same reasons as above, plus the fact git dependencies break any downstream install that lacks repository access.

``uv`` sources form, which keeps the git URL out of the dependency list::

    [project]
    dependencies = [
        "datamasque-python",
    ]

    [tool.uv.sources]
    datamasque-python = { git = "https://github.com/datamasque/datamasque-python.git", rev = "ab12cd34" }

With Poetry::

    [tool.poetry.dependencies]
    datamasque-python = { git = "https://github.com/datamasque/datamasque-python.git", rev = "ab12cd34" }

Use ``git+ssh://git@github.com/...`` instead of ``https`` if the consumer builds somewhere without an HTTPS credential for the repository.

PEP 508 direct reference,
which ``pip`` and ``uv`` both understand::

    dependencies = [
        "datamasque-python @ git+https://github.com/datamasque/datamasque-python.git@ab12cd34",
    ]
