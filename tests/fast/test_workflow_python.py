"""Every hosted job runs the project's Python only after a step of the same job installed the pinned requirements, on the one pinned Python.

A hosted runner's Python holds none of the project's packages, so a module that imports one fails on its first line. No word of a step is left out: every word
that names a Python, wherever it stands (in ``$(...)``, backquotes or quotation marks, after ``env``, ``sudo``, ``&&`` or an assignment, in the step's shell,
environment or inputs), is a finding unless it is one of the two that the set-up gives and its installation came before. So is every ``make``, whose targets
run ``.venv``, and every word that can give a later command another Python. A command that this check cannot read is a finding too, never a pass: one that a
variable or a pattern names, also in the text that a shell is given, a script file, ``eval`` or ``source``, an option or a variable for ``make``, an action of
the repository.

Failure modes, each with a planted case: no install step, an install step after the command, one with a condition or one that may fail, an install without the
hashes, an install into another Python than the one that runs the command (``make setup`` installs into ``.venv``), a module or an installation on another name
or path of Python than the set-up gives, another ``PYTHON`` for the Makefile, a Python version that is a series and not one release, a job that sets up no
Python or does so under a condition, an installation before the set-up, which goes into the runner's own Python, and a set-up after the installation, which
puts another Python in its place.

Limit: a program that runs Python under a name of its own (``ansible-playbook``, ``.venv/bin/pre-commit``) and the text of another action are not read.
"""

from __future__ import annotations

import posixpath
import re
import unittest
from collections.abc import Iterator

from scripts.stack.yaml_text import load_yaml
from tests.fast.git_fixture import ROOT
from tests.fast.test_ci_workflow import PYTHON

WORKFLOWS = ROOT / ".github" / "workflows"
INSTALL = "pip install --require-hashes --requirement requirements.txt"
INSTALLS = {f"python -m {INSTALL}": "python", "make setup": ".venv"}
# The two interpreters that the set-up gives, each with the place of its packages: setup-python's command and the one that ``make setup`` makes.
GIVEN = {"python": "python", ".venv/bin/python": ".venv"}
NAMES_PYTHON = re.compile(r"python|pypy", re.IGNORECASE)
# The inputs of setup-python that leave its Python in place for the later steps.
SETUP_INPUTS = ("python-version", "cache", "cache-dependency-path")
# The variables that give a later command, or the Makefile, another Python. Each setting of pip (``PIP_``) counts too: it can put the packages elsewhere.
CHANGES = ("PYTHON", "MAKEFLAGS", "GNUMAKEFLAGS", "MAKEFILES", "PATH", "GITHUB_PATH", "GITHUB_ENV")
KEYWORDS = ("if", "then", "elif", "else", "while", "until", "do", "!", "{")
WRAPPERS = ("command", "env", "exec", "nice", "nohup", "sudo", "time", "timeout", "xargs")
VARIABLE = re.compile(r"\$[\w{]")
SHELL = re.compile(r"(?:ba|da|z)?sh")


def unquoted(script: str) -> str:
    """The text with its continued lines joined and without quotation marks and backslashes, so that none of them can hide a word. The bracket of a list
    that a variable is set to (``a=(b)``) starts no command, so it goes too."""
    return re.sub(r"[\\\"']", "", script.replace("\\\n", "")).replace("=(", "=")


def texts(node: object) -> Iterator[str]:
    """Every key and value of a part of a workflow."""
    if isinstance(node, dict):
        for key, value in node.items():
            yield str(key)
            yield from texts(value)
    elif isinstance(node, list):
        for value in node:
            yield from texts(value)
    elif node is not None:
        yield str(node)


def readable(command: str) -> bool:
    """Whether the words of one command say what it runs."""
    words, wrapped = command.split(), False
    while words and (words[0] in KEYWORDS + WRAPPERS or re.match(r"\w+\+?=", words[0])):
        wrapped |= words.pop(0) in WRAPPERS
    if not words:
        return True
    if re.search(r"[*?].|.[*?\[]", words[0]) or words[0] in ("eval", "source", ".") or any(map(VARIABLE.search, words if wrapped else words[:1])):
        return False
    if any(word.endswith((".py", ".sh")) for word in words) and not any(map(NAMES_PYTHON.search, words)):
        return False
    for place, word in enumerate(words):
        given, name = words[place + 1 :], posixpath.basename(word)
        if SHELL.fullmatch(name):
            return bool(given and re.fullmatch(r"-\w*c", given[0])) and readable(" ".join(given[1:]))
        if name == "make":
            return all(re.fullmatch(r"\w[\w-]*|\w+=.*|\d*[<>]+[^$]*", text) for text in given)
    return True


def names(text: str) -> tuple[list[str], set[str]]:
    """The findings of the words of ``text``, and the places whose packages those words need."""
    found, needed = [], set()
    for word in re.split(r"[\s=:;&|()<>`]+", unquoted(text)):
        if (variable := word.strip("${}+")) in CHANGES or variable.startswith("PIP_"):
            found.append(f"it names {variable}, which changes the Python or the packages of a later command")
        elif word in GIVEN:
            needed.add(GIVEN[word])
        elif NAMES_PYTHON.search(word):
            found.append(f"it runs {word}, which is not the command that the set-up gives")
        elif posixpath.basename(word) == "make":
            needed.add(".venv")
    return found, needed


def early(needed: set[str], ready: set[str], pinned: bool) -> list[str]:
    found = ["it runs Python before a step set up the pinned Python"] if needed and not pinned else []
    return found + [f"it runs Python on {place} before a step installed the pinned requirements there" for place in sorted(needed - ready)]


def job_problems(shared: str, steps: list[dict[str, object]]) -> Iterator[str]:
    """What a job runs too early or on another Python: ``shared`` is the text of the settings that hold for each of its ``steps``."""
    found, needed = names(shared)
    yield from [*found, *early(needed, set(), False)]
    ready: set[str] = set()
    pinned = False
    for step in steps:
        script, action = str(step.get("run", "")), str(step.get("uses", ""))
        always = "if" not in step and "continue-on-error" not in step
        read = ["run", "shell", "env", "with"]
        if action.startswith("actions/setup-python@"):
            ready, pinned, read = set(), always, ["env"]
            given = step.get("with")
            if not isinstance(given, dict) or given.get("python-version") != PYTHON:
                yield f"its Python is not the release {PYTHON}"
            unknown = [name for name in given if name not in SETUP_INPUTS] if isinstance(given, dict) else []
            yield from (f"its set-up has the input {name}, which this check does not know" for name in unknown)
        found, needed = names("\n".join(texts([step.get(key) for key in read])))
        yield from found
        commands = [action] if action.startswith("./") else [part.strip() for part in re.split(r"[\n;&|()`]", unquoted(script))]
        yield from (f"this check cannot read the command {command}" for command in commands if action.startswith("./") or not readable(command))
        installed = INSTALLS.get(script.strip())
        if installed is None:
            yield from early(needed, ready, pinned)
        elif pinned and always:
            ready.add(installed)


def problems(text: str) -> list[str]:
    """The findings of the workflow ``text``, each once, by its job."""
    workflow = load_yaml(text)
    if not isinstance(workflow, dict):
        raise TypeError("a workflow is a mapping")
    shared = [workflow.get("env"), workflow.get("defaults")]
    found = []
    for name, job in workflow["jobs"].items():
        settings = "\n".join(texts([*shared, job.get("env"), job.get("defaults")]))
        found += [f"{name}: {problem}" for problem in job_problems(settings, job["steps"])]
    return list(dict.fromkeys(found))


class WorkflowPythonTest(unittest.TestCase):
    def test_each_workflow_installs_the_pinned_requirements_before_it_runs_a_module(self) -> None:
        names = sorted(path.name for path in WORKFLOWS.iterdir())
        self.assertEqual(["ci.yml", "deploy.yml"], names)
        for name in names:
            with self.subTest(workflow=name):
                text = (WORKFLOWS / name).read_text()
                self.assertRegex(text, r"\bpython -m |\bmake ")
                self.assertEqual([], problems(text))

    def test_make_setup_installs_the_same_pinned_requirements(self) -> None:
        setup = (ROOT / "Makefile").read_text().partition("\nsetup:\n")[2].partition("\n\n")[0]
        self.assertIn(f"\t$(PYTHON) -m {INSTALL}\n", setup)
        self.assertIn("PYTHON := .venv/bin/python\n", (ROOT / "Makefile").read_text())

    def test_a_job_that_runs_a_module_too_early_or_on_another_python_is_named(self) -> None:
        install, check = f"      - run: python -m {INSTALL}\n", "      - run: python -m scripts.infra.host check\n"
        setup = f'      - uses: actions/setup-python@0 # a pin\n        with:\n          python-version: "{PYTHON}"\n'
        series = setup.replace(PYTHON, PYTHON.rpartition(".")[0])
        condition = "        if: failure()\n"
        early = "job: it runs Python on {} before a step installed the pinned requirements there"
        other = "job: it runs {}, which is not the command that the set-up gives"
        unset, wrong = "job: it runs Python before a step set up the pinned Python", f"job: its Python is not the release {PYTHON}"
        override = "job: it names {}, which changes the Python or the packages of a later command"
        unread = "job: this check cannot read the command {}"
        whole = setup + install + "      - run: make setup\n"
        with_make = "      - run: make setup\n      - run: make check\n      - run: .venv/bin/python -m scripts.quality.headroom\n"
        cases = {
            "the control": (setup + install + check, []),
            "the control with make": (setup + with_make, []),
            "the control that runs no Python": ("      - run: echo done\n", []),
            "no install step": (setup + check, [early.format("python")]),
            "an install step after the command": (setup + check + install, [early.format("python")]),
            "an install step with a condition": (setup + install + condition + check, [early.format("python")]),
            "an install without the hashes": (setup + install.replace("--require-hashes ", "") + check, [early.format("python")]),
            "an install into the other Python": (setup + "      - run: make setup\n" + check, [early.format("python")]),
            "a make target with no install": (setup + "      - run: make check\n", [early.format(".venv")]),
            "a series of Python": (series + install + check, [wrong]),
            "a series of Python and no install step": (series + check, [wrong, early.format("python")]),
            "no set-up": (install + check, [unset, early.format("python")]),
            "no set-up with make": ("      - run: make setup\n      - run: make check\n", [unset, early.format(".venv")]),
            "a module on another name": (setup + install + check.replace("python", "python3"), [other.format("python3")]),
            "a module on another path": (setup + install + check.replace("python", "/usr/bin/python3"), [other.format("/usr/bin/python3")]),
            "a module on the other name of the set-up's own folder": (
                setup + with_make.replace("bin/python", "bin/python3"),
                [other.format(".venv/bin/python3")],
            ),
            "an installation on another name": (setup + install.replace("python", "python3.14") + check, [other.format("python3.14"), early.format("python")]),
            "a second installation on another path": (
                setup + install + install.replace("python", "/usr/bin/python3") + check,
                [other.format("/usr/bin/python3")],
            ),
            "a make target on another path": (
                setup + with_make + "      - run: make check PYTHON=/usr/bin/python3\n",
                [override.format("PYTHON"), other.format("/usr/bin/python3")],
            ),
            "another name in quotes in a script": (setup + install + '      - run: |\n          "python3" -I check.py\n', [other.format("python3")]),
            "a set-up with a condition": (setup + condition + install + check, [unset, early.format("python")]),
            "a set-up after the installation": (install + setup + check, [early.format("python")]),
            "a second set-up after the installation": (setup + install + setup + check, [early.format("python")]),
            "a second set-up after make's installation": (setup + "      - run: make setup\n" + setup + "      - run: make check\n", [early.format(".venv")]),
        }
        # Each form of a command that runs Python: with no installation it is too early, and with both installations it passes.
        module = "python -m scripts.infra.host check"
        for form in (
            f"result=$({module})",
            f'result="$({module})"',
            f"result=`{module}`",
            f"env A=1 {module}",
            f"sudo {module}",
            f"true && {module}",
            f"A=1 {module}",
            f"bash -c '{module}'",
            f"if ! {module}; then exit 1; fi",
            f"{{ {module}; }}",
            "python \\\n  -m scripts.infra.host check",
            "python scripts/infra/host.py",
            "python < check.txt",
            "python -m pip list",
            '"python" -I check.py',
        ):
            cases[f"too early: {form}"] = (setup + self.step(form), [early.format("python")])
            cases[f"in time: {form}"] = (whole + self.step(form), [])
        for form in (
            "make check A=$B 2>&1 > log",
            "env A=1 make check",
            "sudo make check",
            "A=1 make check",
            "result=$(make check)",
            "make setup && make check",
            "/usr/bin/make check",
        ):
            cases[f"too early: {form}"] = (setup + self.step(form), [early.format(".venv")])
            cases[f"in time: {form}"] = (whole + self.step(form), [])
        # Each of these is a finding after both installations too.
        for form, expected in (
            ("make test-fast PYTHON=python", [override.format("PYTHON")]),
            ("PYTHON=python make -e test-fast", [override.format("PYTHON"), unread.format("PYTHON=python make -e test-fast")]),
            ("make check $EXTRA", [unread.format("make check $EXTRA")]),
            ("make check > log $EXTRA", [unread.format("make check > log $EXTRA")]),
            ("make -f other.mk check", [unread.format("make -f other.mk check")]),
            ("MAKEFLAGS=$FLAGS make check", [override.format("MAKEFLAGS")]),
            ("echo /opt/other/bin >> $GITHUB_PATH", [override.format("GITHUB_PATH")]),
            ("PIP_TARGET=/tmp/deps python -m pip list", [override.format("PIP_TARGET")]),
            ("bash -c '$TOOL -m scripts.x'", [unread.format("bash -c $TOOL -m scripts.x")]),
            ("sh -ec 'A=$B $TOOL check'", [unread.format("sh -ec A=$B $TOOL check")]),
            ("echo A=1 >> ${GITHUB_ENV}", [override.format("GITHUB_ENV")]),
            ("PATH=/opt/other/bin:$PATH python -m scripts.x", [override.format("PATH")]),
            ('pyth"on3" -m scripts.x', [other.format("python3")]),
            ("pyth\\on3 -m scripts.x", [other.format("python3")]),
            ("$python -m scripts.x", [other.format("$python"), unread.format("$python -m scripts.x")]),
            ("$TOOL check", [unread.format("$TOOL check")]),
            ("env A=1 ${TOOL} check", [unread.format("env A=1 ${TOOL} check")]),
            ("result=$($TOOL check)", [unread.format("$TOOL check")]),
            ("${{ matrix.python }} -m scripts.x", [other.format("matrix.python"), unread.format("${{ matrix.python }} -m scripts.x")]),
            ("pyth?n -m scripts.x", [unread.format("pyth?n -m scripts.x")]),
            ("pyth${x}on3 -m scripts.x", [unread.format("pyth${x}on3 -m scripts.x")]),
            ("sudo -u other pyth${x}on3 -m scripts.x", [unread.format("sudo -u other pyth${x}on3 -m scripts.x")]),
            ("./scripts/x.py", [unread.format("./scripts/x.py")]),
            ("bash scripts/x.sh", [unread.format("bash scripts/x.sh")]),
            ("./x.sh", [unread.format("./x.sh")]),
            ("source .venv/bin/activate", [unread.format("source .venv/bin/activate")]),
            (". ./x", [unread.format(". ./x")]),
            ("eval $TEXT", [unread.format("eval $TEXT")]),
            ("pypy3 -m scripts.x", [other.format("pypy3")]),
        ):
            cases[f"a finding: {form}"] = (whole + self.step(form), [f"{text}" for text in expected])
        cases |= {
            "a step whose shell is Python": (setup + "      - run: pass\n        shell: python\n", [early.format("python")]),
            "a step whose shell is another Python": (whole + "      - run: pass\n        shell: python3 {0}\n", [other.format("python3")]),
            "a step whose environment names another Python": (whole + "      - run: make check\n        env: {PYTHON: python}\n", [override.format("PYTHON")]),
            "an install step that may fail": (setup + install + "        continue-on-error: true\n" + check, [early.format("python")]),
            "an install step that puts the packages elsewhere": (
                setup + install + "        env: {PIP_TARGET: /tmp/deps}\n" + check,
                [override.format("PIP_TARGET")],
            ),
            "a set-up that leaves the runner's own Python in its place": (
                setup + "          update-environment: false\n" + install + check,
                ["job: its set-up has the input update-environment, which this check does not know"],
            ),
            "a set-up with the inputs that this check knows": (setup + "          cache: pip\n          cache-dependency-path: x\n" + install + check, []),
            "an action of the repository": (whole + "      - uses: ./.github/actions/x\n", [unread.format("./.github/actions/x")]),
        }
        for label, (steps, expected) in cases.items():
            with self.subTest(label=label):
                self.assertEqual(expected, problems(f"jobs:\n  job:\n    steps:\n{steps}"))
        for place in ("", "    "):
            head = f"{place}defaults: {{run: {{shell: python}}}}\n{place}env: {{PYTHON: python3}}\n"
            text = f"{'' if place else head}jobs:\n  job:\n{head if place else ''}    steps:\n{whole}"
            with self.subTest(place=place or "workflow"):
                self.assertEqual([override.format("PYTHON"), other.format("python3"), unset, early.format("python")], problems(text))

    @staticmethod
    def step(script: str) -> str:
        return "      - run: |\n" + "".join(f"          {line}\n" for line in script.splitlines())


if __name__ == "__main__":
    unittest.main()
