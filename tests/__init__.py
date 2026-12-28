"""Importing a test drops the Git variables that point a command at one repository, and keeps the index that a hook names.

A hook of a linked worktree runs with ``GIT_DIR`` set to that worktree's folder under the shared Git folder, and the hook's test run inherits it. A
``git init`` that inherits it, also one that names another folder, writes ``core.bare = true`` into the config that every checkout reads. Python imports this
package before the test modules that are named ``tests.*``, so the drop covers them and each program that they start, in the commit hook, the push gate and a
run by hand. A module that is loaded as a top-level module skips this package, so the shared helpers of ``tests.fast.git_fixture`` give each Git command for a
scratch repository an environment without any Git variable. This drop is the second line.

``GIT_INDEX_FILE`` stays: in a partial commit it names the index that holds what the commit holds, and the checks of the project's files read it. A Git
command for another repository that inherited it would write that index, which is why such a command never inherits the caller's environment.
"""

from __future__ import annotations

import os

# Git's own list, which ``git rev-parse --local-env-vars`` prints, without ``GIT_INDEX_FILE``.
for _name in (
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CONFIG",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_PARAMETERS",
    "GIT_DIR",
    "GIT_GRAFT_FILE",
    "GIT_IMPLICIT_WORK_TREE",
    "GIT_NO_REPLACE_OBJECTS",
    "GIT_OBJECT_DIRECTORY",
    "GIT_PREFIX",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_WORK_TREE",
):
    os.environ.pop(_name, None)
