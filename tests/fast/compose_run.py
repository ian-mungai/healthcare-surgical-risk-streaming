"""The words of a ``docker compose run`` command that a runner not moved yet writes by hand, read in Compose's own order: the one reader that the shared
Spark launch (``tests/e2e/spark_launch.launch_in_slot``) and the source scan of the Spark one-offs (``tests/fast/test_e2e_runner_services``) use, so no two of
them read one command two ways. A runner on the typed launch (rule M4.3, ``tests.fast.compose_model``) passes no such words, and the helper builds its command
with ``--no-deps`` by construction; the reader goes with the last runner that writes its own.

Failure modes (written before the code), each with the rule that closes it.

1. A Compose option stands after the service name and a check credits it, but Compose reads its flags only up to the service (``run`` sets no interspersed
   flags): the rest are the job's arguments, so ``--no-deps`` there starts every dependency. Closed: the reader stops at the first word that is no option and no
   option's value (or the word after ``--``); only an option before it counts.
2. A value-taking option's value looks like an option (``--name --no-deps``, ``-e --no-deps``) and a check credits it as the option. Closed: a value-taking
   option takes the next word whatever it looks like.
3. An option is written in a form that a check does not see: attached (``-vname:/x``, ``--volume=name:/x``, ``-v=name:/x``), in a cluster of short flags
   (``-Tvname:/x``). Closed: the reader splits each word the way Compose's flag library does.
4. A boolean option is switched off (``--no-deps=false``), or switched off and on again, and a check credits the word. Closed: a boolean option counts by its
   value, and the last occurrence of a repeated option wins.
5. An option that the reader does not know could take a value or change what the command makes. Closed: an unknown option is a ``ValueError``; nothing is
   guessed.
"""

from __future__ import annotations

from collections.abc import Sequence

# The options of ``docker compose`` that stand before the subcommand, and the ones of them that take a value (also in the attached form of a short option).
GLOBAL_VALUED = {"--ansi", "--env-file", "--file", "--parallel", "--profile", "--progress", "--project-directory", "--project-name"}
GLOBAL_SHORT = {"f": "--file", "p": "--project-name"}
GLOBAL_FLAGS = {"--all-resources", "--compatibility", "--dry-run"}
# The options of ``docker compose run``: the ones that take a value, the boolean ones and the short names.
RUN_VALUED = {
    "--cap-add",
    "--cap-drop",
    "--entrypoint",
    "--env",
    "--env-from-file",
    "--label",
    "--mount",
    "--name",
    "--publish",
    "--pull",
    "--user",
    "--volume",
    "--workdir",
}
RUN_FLAGS = {
    "--build",
    "--detach",
    "--interactive",
    "--no-TTY",
    "--no-deps",
    "--quiet",
    "--quiet-build",
    "--quiet-pull",
    "--remove-orphans",
    "--rm",
    "--service-ports",
    "--use-aliases",
}
RUN_SHORT = {
    "d": "--detach",
    "e": "--env",
    "i": "--interactive",
    "l": "--label",
    "p": "--publish",
    "P": "--service-ports",
    "q": "--quiet",
    "T": "--no-TTY",
    "u": "--user",
    "v": "--volume",
    "w": "--workdir",
}
BOOLEANS = {
    "1": True,
    "t": True,
    "T": True,
    "true": True,
    "TRUE": True,
    "True": True,
    "0": False,
    "f": False,
    "F": False,
    "false": False,
    "FALSE": False,
    "False": False,
}

# The word of a command that the source scan does not know (a variable): it stands for one word, a value or the service.
UNKNOWN = None

Option = tuple[str, str | None]


def long_option(word: str, valued: set[str], flags: set[str]) -> tuple[Option, bool]:
    """The option that the long ``word`` (``--name`` or ``--name=value``) is, and whether it takes the next word as its value."""
    name, equals, value = word.partition("=")
    if name in valued:
        return (name, value) if equals else (name, None), not equals
    if name in flags:
        return (name, value if equals else None), False
    raise ValueError(f"an option that this reader does not know: {name}")


def short_options(word: str, short: dict[str, str], valued: set[str]) -> tuple[list[Option], bool]:
    """The options of the cluster of short flags ``word`` (``-Td``, ``-vname:/x``, ``-v=name:/x``) and whether the last takes the next word as its value."""
    found: list[Option] = []
    rest = word[1:]
    while rest:
        name = short.get(rest[0])
        if name is None:
            raise ValueError(f"a short option that this reader does not know: -{rest[0]}")
        rest = rest[1:]
        if name not in valued:
            found.append((name, None))
            continue
        if not rest:
            found.append((name, None))
            return found, True
        found.append((name, rest.removeprefix("=")))
        return found, False
    return found, False


def read_options(
    words: Sequence[str | None], start: int, valued: set[str], flags: set[str], short: dict[str, str], stop: str | None = None
) -> tuple[list[Option], int | None]:
    """The options of ``words`` from ``start`` in the order Compose reads them, and the index of the first word that is no option and no option's value (the
    service, or the word after ``--``), or ``None`` when the words end first. An option that takes a value takes the next word whatever it looks like; a word
    of ``None`` (a word that the source does not write) is a value when an option waits for one, else the service. A word that is ``stop`` (the subcommand,
    when the options before it are read) ends the options as well."""
    options: list[Option] = []
    pending: str | None = None
    for index in range(start, len(words)):
        word = words[index]
        if pending is not None:
            options.append((pending, word))
            pending = None
        elif word is UNKNOWN or word == stop:
            return options, index
        elif word == "--":
            return options, index + 1 if index + 1 < len(words) else None
        elif word.startswith("--"):
            option, takes = long_option(word, valued, flags)
            if takes:
                pending = option[0]
            else:
                options.append(option)
        elif word.startswith("-") and len(word) > 1:
            found, takes = short_options(word, short, valued)
            if takes:
                pending = found.pop()[0]
            options.extend(found)
        else:
            return options, index
    return options, None


def last_value(options: Sequence[Option], name: str) -> bool:
    """Whether the boolean option ``name`` is on after the options: the last occurrence wins, a bare option is on, an attached value must be a boolean."""
    state = False
    for found, value in options:
        if found == name:
            if value is None:
                state = True
            elif value in BOOLEANS:
                state = BOOLEANS[value]
            else:
                raise ValueError(f"the boolean option {name} has a value that is no boolean")
    return state


def run_options(words: Sequence[str | None], start: int) -> tuple[list[Option], int | None]:
    """The options of ``docker compose run`` that follow its ``run`` word at ``start - 1`` and the index of the service (``read_options``)."""
    return read_options(words, start, RUN_VALUED, RUN_FLAGS, RUN_SHORT)


def starts_no_dependency(words: Sequence[str | None], start: int) -> bool:
    """Whether the ``run`` command whose options start at ``start`` has the effective ``--no-deps``: switched on before the service. An unknown option is no
    proof, so it is ``False``."""
    try:
        options, _ = run_options(words, start)
        return last_value(options, "--no-deps")
    except ValueError:
        return False


def split(command: Sequence[str]) -> tuple[list[Option], list[Option], int | None]:
    """The options of ``compose`` itself, the options of its ``run`` and the index of the service, in the words ``command`` (the words after the ``compose``
    word, or all of them when there is none). A command that is no ``run``, or holds an option that the reader does not know, is a ``ValueError``."""
    words = list(command)
    start = words.index("compose") + 1 if "compose" in words else 0
    before, found = read_options(words, start, GLOBAL_VALUED, GLOBAL_FLAGS, GLOBAL_SHORT, stop="run")
    if found is None or words[found] != "run":
        raise ValueError("a command of a one-off is a Compose run")
    options, service = run_options(words, found + 1)
    return before, options, service


def command_starts_no_dependency(command: Sequence[str]) -> bool:
    """Whether the Compose command ``command`` has the effective ``--no-deps``, switched on before its service (``split``). A command that cannot be read
    is no proof, so it is ``False``."""
    try:
        _, options, _ = split(command)
        return last_value(options, "--no-deps")
    except ValueError:
        return False
