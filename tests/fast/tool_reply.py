"""The one module through which a phase 2 runner reads what a third-party tool or one of the project's commands replied (owner decision "B", Dec 10 2026, card
"Shared tool-reply module: no runner parses a tool's reply itself"). No runner writes its own reader of these five, and ``tests/fast/test_tool_reply_scan.py``
scans the phase 2 runners for a recap, a number, a timer, a saved label, a memory figure, a deadline or an expected failure that is read outside this module.

Failure mode, written before the code: each runner parsed its tools' replies itself, so a fix of one misread (a count that a recap shows twice, a number with no
line break, a time that includes the call after the named one, a label that holds a pod's name) landed site by site and the next review found the same class
in another runner. Closed here, once:

1. ``recap_line`` and ``recap``: Ansible's recap of one host is one whole line, its seven counts each once and in Ansible's order. A search for some counts
   anywhere in the text, a line with a count twice and a second line of the host are no recap. (The reader that ``tests/e2e/stack_airbyte.py`` kept for the
   playbooks of the deploy, extended to a whole text.)
2. ``probe_number``, ``whole_number``, ``whole_line``, ``published_port``, ``numbered_reply``, ``launch_arguments`` and ``launch_words``: a probe's number is
   read only from exit 0, one whole number line and an empty standard error (``numbered_reply``: exit 0 and a whole number as the first line of a helper's
   reply, the status of an HTTP helper; ``whole_number``: the same for a layer that gives both streams in one text;
   ``whole_line``: the same for one fixed line; ``published_port``: the same for an IPv4 address and a port, with the two streams apart; ``status_line``: the
   status of an HTTP reply from its status line as it arrived). A container that a probe starts is launched with ``--pull never``, once, before its image.
3. ``timed``: the seconds of the one call that is named, read around that call and nothing else.
4. ``Evidence``: the lines that a runner keeps of its commands, built only from a fixed label that the run declared, a status (an exit code, or a word of
   ``STATUS_WORDS``), a count and a flag. A label that was not declared, and so any text that a command or a cluster gave, is refused,
   and the refusal holds none of it.
5. ``own_reply``: the whole reply of a command, with the row that the caller expects and exactly the product lines that its own command prints (none, or one
   whole line for each pattern). The reply of another command that ends with the same row is no pass of this one. ``own_lines``: the same for a script
   that prints fixed lines and no row of the result table (the user and group numbers of the Nessie server).

Part B added the readers that the remaining runners needed: ``timed_out_reply`` (what a command wrote before its deadline, each byte kept for the search for
a secret, with the deadline as a fact of the status), ``passed_deadline`` and ``own_failure`` (the one condition of a credit for an expected failure, which no
deadline meets), ``memory_usage`` and ``memory_rows`` (the memory column of ``docker stats``, in Docker's one binary form), ``trailing_status`` (curl's
status line after the body), ``whole_port`` (``published_port`` for a layer that gives both streams in one text), ``whole_numbers`` (one line of the
runner's own fixed form with whole numbers in it), ``meminfo_kib`` (one figure of ``/proc/meminfo``), ``clock_reading`` (``date +%s.%N``),
``whole_rows`` (the whole lines of a listing, from a layer that hands standard output alone), ``one_container`` (the one full ID of a container listing),
``keyed`` (rows as a dictionary, and none when a key is there twice) and ``topic_summary`` (the whole ``kafka-topics --describe`` of the asked topic). Each
reader of a whole reply takes the two streams apart, or one text where its name is ``whole_number``, ``whole_port``, ``whole_rows`` or ``one_container``.

Fix round 4 of part B, predict, then compare: a reader whose reply has more than one line builds the whole text that the tool must print from what the runner
knows, with a hole for each measured value alone, and compares the reply with it. No row reaches a dictionary or a set before it is judged: a row has its
place in the predicted text, or ``keyed`` refuses its key when it is there twice.

Reused and not added again: ``tests/fast/closed_reply.job_product`` (the whole reply with the expected row, ``process_reply`` underneath),
``tests/fast/whole_reply.lines_match`` and ``tool_lines`` (whole lines of their exact form). ``tests/fast/container_reply.describes`` reads a ``docker inspect``
document and none of the five.
"""

from __future__ import annotations

import re
import subprocess
import time
from collections.abc import Callable, Collection, Iterable, Sequence
from dataclasses import dataclass
from typing import NamedTuple

from tests.fast.closed_reply import job_product
from tests.fast.whole_reply import lines_match, lines_text, tool_lines

RECAP_FIELDS = ("ok", "changed", "unreachable", "failed", "skipped", "rescued", "ignored")
# The words of a command's ending that the run keeps beside, or in the place of, an exit code.
STATUS_WORDS = ("timed_out", "host_error", "not_run")
LONGEST_NUMBER = 19
NUMBER_LINE = re.compile(rf"(?:0|[1-9][0-9]{{0,{LONGEST_NUMBER - 1}}})")
FIXED_LABEL = re.compile(r"[A-Za-z][A-Za-z0-9 ._:/<>=,'-]{0,79}")
LOWEST_STATUS, HIGHEST_STATUS = -128, 255
LARGEST_COUNT = 2**63 - 1
# A count of the recap: a whole number of at most 19 digits and no leading zero, so ``int`` never meets a text of thousands of digits.
COUNT = rf"(?:0|[1-9][0-9]{{0,{LONGEST_NUMBER - 1}}})"


class Recap(NamedTuple):
    """The seven counts of Ansible's recap line of one host, in Ansible's order."""

    ok: int
    changed: int
    unreachable: int
    failed: int
    skipped: int
    rescued: int
    ignored: int

    def summary(self) -> tuple[int, int, int]:
        """The changed, unreachable and failed counts, which the runners read."""
        return self.changed, self.unreachable, self.failed


def named_host_pattern(host: str) -> re.Pattern[str]:
    """Any line that opens as a recap line of ``host`` under any spelling: white space of any kind before the name, the name in any letter case, white space
    of any kind (or none) before the colon. A second line of the host that no search for the recap's own form finds is still named by it."""
    return re.compile(rf"\s*{re.escape(host)}\s*:", re.IGNORECASE)


def names_host(line: str, host: str) -> bool:
    """Whether ``line`` is a line of ``host`` in the recap's form under any spelling (``named_host_pattern``), whole or not."""
    return bool(host) and named_host_pattern(host).match(line) is not None


def recap_line(line: str, host: str) -> Recap | None:
    """The counts of ``line`` when it is the whole recap line of ``host``
    (``host : ok=.. changed=.. unreachable=.. failed=.. skipped=.. rescued=.. ignored=..``,
    with only spaces between the parts and around the line), each of the seven counts once, in order and a bounded whole number, else None."""
    if not host:
        return None
    counts = " +".join(f"{name}=(?P<{name}>{COUNT})" for name in RECAP_FIELDS)
    found = re.fullmatch(rf"{re.escape(host)} +: {counts}", line.strip(" "))
    if found is None:
        return None
    numbers = [int(found[name]) for name in RECAP_FIELDS]
    return Recap(*numbers) if all(number <= LARGEST_COUNT for number in numbers) else None


def recap(text: str, host: str) -> Recap | None:
    """The counts of the one line of ``host`` in the whole ``text`` of an Ansible run (every line, the last included, ended by its line break), when exactly
    one line names the host and it is the whole recap line, else None. A line names the host when it opens with the host's name and a colon under any spelling
    (``named_host_pattern``: no space, a tab, another letter case): a second line of the host, whatever its counts, a line of the host that is not whole and a
    text with no such line give None, and so does a line that holds the counts inside a longer one."""
    if not host or not text.endswith("\n"):
        return None
    named = [line for line in text[:-1].split("\n") if named_host_pattern(host).match(line)]
    return recap_line(named[0], host) if len(named) == 1 else None


# The counts that a runner compares when the run printed no whole recap of its host: no expectation of a run (0 changes, 0 failures) equals it.
NO_RECAP = (-1, -1, -1)


def recap_summary(text: str, host: str) -> tuple[int, int, int]:
    """The changed, unreachable and failed counts of ``recap(text, host)``, or ``NO_RECAP`` when the text holds no whole recap line of the host."""
    found = recap(text, host)
    return found.summary() if found is not None else NO_RECAP


def probe_number(code: int, out: object, err: object) -> int | None:
    """The number of a probe that exited 0, wrote one whole line that is one whole number (at most ``LONGEST_NUMBER`` digits, no sign and no leading zero) and
    wrote nothing on standard error (``tool_lines``), else None."""
    found = tool_lines(code, out, err, NUMBER_LINE)
    return int(found[0].group(0)) if found is not None and len(found) == 1 else None


def whole_number(code: int, out: object) -> int | None:
    """The number that a command printed, when it exited 0 and ``out`` is exactly one whole number line (the form of ``probe_number``). ``out`` is both
    streams in one text, from a layer that merges them: any text beside the number, a warning included, gives None. A layer that has the streams apart uses
    ``probe_number`` (``tests/fast/test_tool_reply_scan.py`` holds the callers to that)."""
    found = tool_lines(code, out, "", NUMBER_LINE)
    return int(found[0].group(0)) if found is not None and len(found) == 1 else None


def whole_line(code: int, out: object, err: object, line: str) -> bool:
    """Whether a command exited 0, wrote nothing on standard error and wrote exactly ``line`` and one line break (``tool_lines``): the text is compared as it
    is, never as a pattern, never stripped, and the two streams are the caller's apart."""
    found = tool_lines(code, out, err, re.compile(re.escape(line)))
    return found is not None and len(found) == 1


# One octet of an IPv4 address: 0 to 255, no leading zero (the same address in another notation is no address of this form).
OCTET = r"(?:25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])"
# One line of ``docker compose port``: an IPv4 address (each octet from 0 to 255), a colon and the port, which has no leading zero.
PORT_LINE = re.compile(rf"(?:{OCTET}\.){{3}}{OCTET}:([1-9][0-9]{{0,4}})")


def published_port(code: int, out: object, err: object) -> int | None:
    """The port of a published address that a command printed (``docker compose port``), when it exited 0, wrote nothing on standard error and ``out`` is
    exactly one whole line of an IPv4 address (each octet from 0 to 255) and a port from 1 to 65535, else None. The two streams are the caller's apart: an
    address that only the error output holds, or a notice beside it, is no reply, and ``out`` is as the command wrote it (a bare carriage return stays one)."""
    found = tool_lines(code, out, err, PORT_LINE)
    if found is None or len(found) != 1:
        return None
    port = int(found[0].group(1))
    return port if port <= 65535 else None


def numbered_reply(code: int, out: object) -> tuple[int, str] | None:
    """The number and the text of a helper that exited 0 and wrote a whole number on its first line and the text of its reply after it (the status of an HTTP
    helper and the body), else None. The number is the same whole form as ``probe_number``; the error output is the caller's, and is read apart."""
    if code != 0 or not isinstance(out, str) or "\n" not in out:
        return None
    first, _, text = out.partition("\n")
    return (int(first), text) if re.fullmatch(NUMBER_LINE, first) else None


# The status line of an HTTP reply as the bytes arrived: ``HTTP/1.0`` or ``HTTP/1.1``, one space, a status from 100 to 599, and a space with a reason of
# printable ASCII, a tab or a byte above ASCII, or no reason; then a carriage return and a line feed. ``http.client`` reads a bare carriage return, a tab, a
# vertical tab or a line feed alone as white space or a line end, so a line like ``HTTP/1.1 200<CR>{}`` would be a reply of status 200 to it.
# The most interim replies (status 100) that precede the final one.
INTERIM_REPLIES = 8
STATUS_LINE = re.compile(rb"HTTP/1\.[01] ([1-5][0-9]{2})(?: [\t\x20-\x7e\x80-\xff]*)?\r\n")


def status_line(received: object) -> int | None:
    """The status code of the reply whose bytes (``bytes``, or the text of them as Latin-1) ``received`` hold, from its one final status line, else None.
    The line is in the exact form of ``STATUS_LINE``; a line with a carriage return, a tab, a control byte or a line feed alone, a code that is not three
    digits from 100 to 599 and a line that is cut are no status line, whatever a client made of them. Interim replies of status 100 before it
    (``http.client`` skips them too) are read through, each one's status line in the same form and its header block ending with an empty line, and at most
    ``INTERIM_REPLIES`` of them."""
    if isinstance(received, str):
        try:
            received = received.encode("latin-1")
        except UnicodeEncodeError:
            return None
    if not isinstance(received, bytes | bytearray):
        return None
    data, start = bytes(received), 0
    for _ in range(INTERIM_REPLIES + 1):
        end = data.find(b"\n", start)
        found = STATUS_LINE.fullmatch(data[start : end + 1]) if end >= 0 else None
        if found is None:
            return None
        if int(found[1]) != 100:
            return int(found[1])
        blank = data.find(b"\r\n\r\n", end - 1)
        if blank < 0:
            return None
        start = blank + 4
    return None


def launch_words(words: Sequence[str]) -> list[str]:
    """The arguments of a ``docker run`` that a probe or a one-off starts, given as ``run`` and the rest: ``--pull never`` is put right after ``run`` and so
    before the image, whatever place the image has in the rest, so the container starts from the image on this computer and a missing image is a refusal,
    never a pull. A word that names a pull (``--pull`` or ``--pull=...``) anywhere in ``words`` is refused, and so are words that do not start with ``run``."""
    if not words or words[0] != "run":
        raise ValueError("the launch rule is for a docker run")
    if any(word == "--pull" or word.startswith("--pull=") for word in words):
        raise ValueError("the launch rule puts --pull never itself")
    return ["run", "--pull", "never", *words[1:]]


def launch_arguments(options: Sequence[str], image: str, command: Sequence[str] = ()) -> list[str]:
    """The arguments of ``docker run`` for a container of a probe, ``launch_words`` of its options, its image and its command."""
    return launch_words(["run", *options, image, *command])


@dataclass(frozen=True)
class Timed[T]:
    value: T
    seconds: float


def timed[T](call: Callable[[], T], clock: Callable[[], float] | None = None) -> Timed[T]:
    """The value of ``call`` and the seconds that it took: the clock (``time.monotonic``, looked up when ``timed`` runs, so a test that replaces the clock of
    the ``time`` module is read) is read once before the call and once after it, and nothing else is inside. A call that raises gives no time. A clock that
    went back is refused."""
    read = clock if clock is not None else time.monotonic
    started = read()
    value = call()
    seconds = read() - started
    if seconds < 0:
        raise ValueError("the clock went back")
    return Timed(value, seconds)


class EvidenceRefused(ValueError):
    """A line of evidence that was refused. It names the kind of refusal only, never the label, the status or the text that was refused."""


class Evidence:
    """The lines of evidence of one run: a fixed label that the run declared, and a status, a count or a flag.
    Anything else is refused, so no text of a command,
    a pod or an environment reaches a kept line."""

    def __init__(self, labels: Collection[str]) -> None:
        if not labels or not all(isinstance(label, str) and FIXED_LABEL.fullmatch(label) is not None and label == label.rstrip() for label in labels):
            raise ValueError("a label is a fixed text of words")
        if any("  " in label for label in labels):
            raise ValueError("a label has one space between words")
        self.labels = frozenset(labels)

    def label(self, label: object) -> str:
        """``label`` when the run declared it, else a refusal that holds none of it."""
        if not isinstance(label, str) or label not in self.labels:
            raise EvidenceRefused("a label that the run did not declare")
        return label

    def command(self, label: object, status: object) -> str:
        """``== <label>: exit <code>`` for an exit code (an integer, not a flag), or ``== <label>: <word>`` for a word of ``STATUS_WORDS``. The status of a
        deadline (``passed_deadline``) is its word, never the number that the runner gave it."""
        shown = self.label(label)
        if passed_deadline(status):
            status = "timed_out"
        if isinstance(status, str) and status in STATUS_WORDS:
            return f"== {shown}: {status}"
        if type(status) is int and LOWEST_STATUS <= status <= HIGHEST_STATUS:
            return f"== {shown}: exit {status}"
        raise EvidenceRefused("a status that is no exit code and no fixed word")

    def count(self, label: object, number: object) -> str:
        """``<label>: <count>`` for a count, a whole number from 0 up."""
        shown = self.label(label)
        if type(number) is not int or not 0 <= number <= LARGEST_COUNT:
            raise EvidenceRefused("a count that is no whole number")
        return f"{shown}: {number}"

    def flag(self, label: object, value: object) -> str:
        """``<label>: yes`` or ``<label>: no`` for a flag."""
        shown = self.label(label)
        if type(value) is not bool:
            raise EvidenceRefused("a flag that is no flag")
        return f"{shown}: {'yes' if value else 'no'}"


def own_reply(code: int, out: str, err: str, *, row: str, lines: Sequence[re.Pattern[str]] = (), warnings: Collection[str] = ()) -> list[re.Match[str]] | None:
    """The reply of one command that is whole and its own: it ends with the row ``row`` that the caller expects (``job_product``: exit status, closed row, no
    other row, no cut line) and its product is exactly one whole line for each pattern of ``lines``, in order, or nothing when there is none. The matches
    of the lines, an empty list for no product, or None. Another command's product beside the same row, no product beside a product's patterns, a line more
    and a product where none is expected all give None."""
    product = job_product(code, out, err, row=row, warnings=warnings)
    if product is None:
        return None
    if not lines:
        return [] if product == "" else None
    return lines_match(product, lines)


def own_lines(code: int, out: object, err: object, lines: Sequence[str]) -> bool:
    """Whether a script that prints fixed lines and no row of the result table exited 0, wrote nothing on standard error and wrote exactly ``lines``, each
    once, in order and ended by its line break. The lines are compared as text, never as patterns: a part of the lines, a cut line, a line
    more and a warning are no pass."""
    if isinstance(lines, str) or not lines or not all(isinstance(line, str) and line and "\n" not in line for line in lines):
        raise ValueError("the lines of a reply are one or more texts without a line break")
    return code == 0 and err == "" and isinstance(out, str) and out == "".join(f"{line}\n" for line in lines)


# The exit status that a runner gives a command that passed its deadline, the status of ``timeout``. A caller that keeps its own status (255) passes it.
TIMED_OUT = 124


class DeadlineStatus(int):
    """The exit status of a command that passed its deadline: the number that the runner gives it, with the deadline as a fact of its own. SSH ends with 255
    and ``timeout`` with 124 themselves, so the number says nothing of a deadline. It is made by ``timed_out_reply`` alone, equals its number and goes
    through every layer that hands the status on as it is (``passed_deadline``)."""

    __slots__ = ()


def passed_deadline(code: object) -> bool:
    """Whether ``code`` is the status of a command that passed the deadline of the runner (``timed_out_reply``), whatever its number. A plain 124 or 255 is
    the command's own ending."""
    return isinstance(code, DeadlineStatus)


def own_failure(code: int, wanted: int | None = None) -> bool:
    """Whether a command ended by itself with a status of failure, of ``wanted`` when it is given: the one condition under which a runner credits a refusal,
    or any other expected failure, that the command's text names. A command that passed its deadline (``passed_deadline``) and one that a signal ended (a
    negative status) wrote no answer, whatever text arrived before, and neither did a success. ``wanted`` is a status of failure (``ValueError``)."""
    if wanted is not None and wanted <= 0:
        raise ValueError("the status of an expected failure is above 0")
    return not passed_deadline(code) and code > 0 and (wanted is None or code == wanted)


def kept_text(value: object) -> str:
    """The text of one stream for a search: bytes read as strict UTF-8, text as it is, nothing as empty. Bytes that are no whole UTF-8 (a character cut at the
    deadline, a byte of another encoding) keep every byte: what is UTF-8 is read, and each other byte is a lone surrogate (``surrogateescape``), so a marker
    beside it is found and the bytes can be had back. A lone surrogate is no character of any answer, so no form of a reader matches such a text there."""
    if isinstance(value, str):
        return value
    if isinstance(value, bytes | bytearray):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return bytes(value).decode("utf-8", "surrogateescape")
    return ""


def timed_out_reply(error: subprocess.TimeoutExpired, code: int = TIMED_OUT) -> tuple[int, str, str]:
    """The reply of a command that passed its deadline: ``code`` as a ``DeadlineStatus`` and the standard output and standard error that arrived before it
    (``TimeoutExpired`` holds them as ``output`` and ``stderr``), each kept whole for the search for a secret (``kept_text``). It is never credited: a status
    of success is refused, and ``own_failure`` is false for it."""
    if not isinstance(error, subprocess.TimeoutExpired):
        raise TypeError("only a deadline's error holds the output that arrived before it")
    if type(code) is not int or code == 0:
        raise ValueError("a timed-out command has a status other than success")
    return DeadlineStatus(code), kept_text(error.output), kept_text(error.stderr)


# Docker's units of memory in ``docker stats``, in MiB: the binary units, which ``docker stats`` prints (``go-units.BytesSize``).
MEMORY_UNITS = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0, "TiB": 1024.0**2}
# One figure of ``docker stats``: a whole number of at most 19 digits, or one with a fraction of at most 19 digits, and one unit of ``MEMORY_UNITS``.
MEMORY_FIGURE = rf"(?:0|[1-9][0-9]{{0,{LONGEST_NUMBER - 1}}})(?:\.[0-9]{{1,{LONGEST_NUMBER}}})?(?:{'|'.join(MEMORY_UNITS)})"
# The memory column of ``docker stats`` (``{{.MemUsage}}``): the usage, `` / `` and the limit, each a figure.
MEMORY_COLUMN = re.compile(rf"(?P<figure>[0-9.]+)(?P<unit>{'|'.join(MEMORY_UNITS)}) / {MEMORY_FIGURE}")
MEMORY_ROW = re.compile(rf"{MEMORY_FIGURE} / {MEMORY_FIGURE}")


def memory_usage(text: object) -> float | None:
    """The used memory in MiB of one memory column of ``docker stats``, when ``text`` is exactly a usage and a limit in Docker's form (``MEMORY_ROW``:
    ASCII digits, an optional fraction, one binary unit, `` / `` between them, no space elsewhere), else None. A decimal unit, a sign, an exponent, padding
    and a line break are no column of this form."""
    if not isinstance(text, str) or MEMORY_ROW.fullmatch(text) is None:
        return None
    found = MEMORY_COLUMN.fullmatch(text)
    return None if found is None else float(found["figure"]) * MEMORY_UNITS[found["unit"]]


def memory_rows(code: int, out: object, err: object) -> list[float] | None:
    """The used memory in MiB of each row of a whole ``docker stats --format '{{.MemUsage}}'`` (``tool_lines``: exit 0, nothing on standard error, whole
    lines only), each row one memory column (``memory_usage``), else None."""
    found = tool_lines(code, out, err, MEMORY_ROW)
    if found is None:
        return None
    used = [memory_usage(match.group(0)) for match in found]
    return [figure for figure in used if figure is not None] if all(figure is not None for figure in used) else None


# The status that curl writes after the body (``--write-out '\\n%{http_code}'``): three ASCII digits, ``000`` when no answer came.
TRAILING_STATUS = re.compile(r"(?P<text>.*)\n(?P<status>[0-9]{3})", re.DOTALL)


def trailing_status(code: int, out: object) -> tuple[int, str] | None:
    """The status and the body of a curl call that exited 0 and wrote the body, one line break and the three digits of the status as its last line, with
    nothing after them, else None. The error output is the caller's, read apart."""
    if code != 0 or not isinstance(out, str):
        return None
    found = TRAILING_STATUS.fullmatch(out)
    return None if found is None else (int(found["status"]), found["text"])


def whole_port(code: int, out: object) -> int | None:
    """``published_port`` for a layer that gives both streams in one text (the convention of ``whole_number``): exit 0 and
    exactly one whole line of an IPv4 address and a port, else None. Any text beside the address, a warning included, gives None."""
    return published_port(code, out, "")


# A number of ``whole_numbers``: the whole form of ``probe_number`` (no sign, no leading zero, ASCII digits).
FORM_NUMBER = f"({NUMBER_LINE.pattern})"


def whole_numbers(code: int, out: object, err: object, form: str) -> tuple[int, ...] | None:
    """The numbers of a reply that is exactly one line of ``form`` and its line break, from a command that exited 0 and wrote nothing on standard error, else
    None. ``form`` is the runner's own fixed text with ``{}`` for each whole number (``"{} {} {} {}"``, ``"health_answer={}"``); every other character of it
    is matched as it is written, so padding, a tab for a space, a sign, a leading zero, a second line and a missing line break give None. A form with no
    ``{}`` or with a line break is no form (``ValueError``)."""
    if "{}" not in form or "\n" in form or "\r" in form:
        raise ValueError("a form of whole_numbers is one line with at least one {}")
    pattern = re.compile(FORM_NUMBER.join(re.escape(part) for part in form.split("{}")))
    found = tool_lines(code, out, err, pattern)
    if found is None or len(found) != 1:
        return None
    return tuple(int(group) for group in found[0].groups())


# One line of ``/proc/meminfo``: a name, a colon, the spaces that align the figures and a whole number, in kB or with no unit (the counts of huge pages).
MEMINFO_LINE = re.compile(rf"(?P<name>[A-Za-z][A-Za-z0-9_()]*):[ ]+(?P<figure>{NUMBER_LINE.pattern})(?P<unit> kB)?")


def meminfo_kib(code: int, out: object, err: object, field: str) -> int | None:
    """The figure in kB of the line ``field`` of ``/proc/meminfo``, from a whole listing (``cat /proc/meminfo`` that exited 0, every line of the form of
    ``MEMINFO_LINE`` and ended by a line break) that holds that line once, with its unit; else None. A line of another form beside the listing, a second line
    of the same name, a figure with no unit and any text on standard error give None."""
    found = tool_lines(code, out, err, MEMINFO_LINE)
    if found is None:
        return None
    named = [line for line in found if line["name"] == field]
    if len(named) != 1 or named[0]["unit"] is None:
        return None
    return int(named[0]["figure"])


# ``date +%s.%N``: the seconds since the epoch, a point and the nanoseconds as nine digits.
CLOCK_LINE = re.compile(rf"({NUMBER_LINE.pattern})\.([0-9]{{9}})")


def clock_reading(code: int, out: object, err: object) -> float | None:
    """The time, to microseconds, that ``date +%s.%N`` printed: exit 0 and exactly one whole line of its form, else None (a second line, padding, a cut
    fraction, a missing line break and any text on standard error included)."""
    found = tool_lines(code, out, err, CLOCK_LINE)
    if found is None or len(found) != 1:
        return None
    return (int(found[0][1]) * 1_000_000 + int(found[0][2]) // 1000) / 1_000_000


def keyed[K, V](pairs: Iterable[tuple[K, V]]) -> dict[K, V] | None:
    """The pairs as a dictionary, or None when a key is there twice, with another value or the same one: the one reducer of rows."""
    items = list(pairs)
    found = dict(items)
    return found if len(found) == len(items) else None


def whole_rows(code: int, out: object, form: re.Pattern[str]) -> list[re.Match[str]] | None:
    """``tool_lines`` for a layer that hands standard output alone: the match of ``form`` on each line of an output of exit 0 whose every line, the last one
    included, is whole, ended by its line break and of the form, else None. Each caller is in ``ONE_TEXT_READS`` (``tests/fast/test_tool_reply_scan.py``)."""
    return tool_lines(code, out, "", form)


# A full container ID, as ``docker compose ps --quiet`` prints it.
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")


def one_container(code: int, out: object) -> str:
    """The one container ID of a listing that exited 0 and printed exactly one whole line, a full ID, else no container (the empty text)."""
    rows = whole_rows(code, out, CONTAINER_ID)
    return rows[0].group(0) if rows is not None and len(rows) == 1 else ""


# The header of ``/proc/net/tcp`` and of ``/proc/net/tcp6``, the digits of their addresses and the width to which Linux fills their lines with spaces.
SOCKET_COLUMNS = "st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode"
SOCKET_WIDTH = 149
SOCKET_TABLES = (
    (f"{'  sl  local_address rem_address   ' + SOCKET_COLUMNS:<{SOCKET_WIDTH}}", 8, SOCKET_WIDTH),
    (f"  sl  {'local_address':<38}{'remote_address':<38}{SOCKET_COLUMNS}", 32, 0),
)
# What follows a socket's state, as ``net/ipv4/tcp_ipv4.c`` writes it: its queues, its timer (0 to 4, and 0 with no time left), its retransmits, its user, its
# probes, its inode, its uses, its place in memory and five figures. A listening socket sends nothing, so only the count of its waiting connections is
# measured before its user. A connection that begins and one that has ended are no whole sockets to Linux: it writes zeros for what they lack and no figures.
SOCKET_USER = r" +(?P<user>[0-9]{1,10})"
SOCKET_PLACE = r" [0-9]{1,20} [0-9]{1,10} [0-9a-f]{16}"
SOCKET_FIGURES = r"(?: [0-9]{1,10}){4} (?:-1|[0-9]{1,10})"
TIME_LEFT = "[0-9A-F]{8,16}"
LISTENING_REST = rf"0A 00000000:[0-9A-F]{{8}} 00:00000000 00000000{SOCKET_USER} +0{SOCKET_PLACE}{SOCKET_FIGURES}"
OTHER_RESTS = (
    rf"0[12345789B] [0-9A-F]{{8}}:[0-9A-F]{{8}} (?:00:00000000|0[1-4]:{TIME_LEFT}) [0-9A-F]{{8}}{SOCKET_USER} +[0-9]{{1,10}}{SOCKET_PLACE}{SOCKET_FIGURES}",
    rf"03 00000000:00000000 01:{TIME_LEFT} [0-9A-F]{{8}}{SOCKET_USER} +0 0 0 [0-9a-f]{{16}}",
    rf"0[56] 00000000:00000000 03:{TIME_LEFT} 00000000 +(?P<user>0) +0 0 [0-9]{{1,10}} [0-9a-f]{{16}}",
)
LARGEST_USER = 2**32 - 1


def socket_rows(digits: int) -> list[re.Pattern[str]]:
    """The forms of a socket after its number, in a table whose addresses have ``digits`` hexadecimal digits: first the one of a listening socket, which has a
    port and no peer, then those of any other state."""
    address, port = rf"[0-9A-F]{{{digits}}}", "[0-9A-F]{4}"
    listens = rf"(?P<address>{address}):(?P<port>(?!0000){port}) {'0' * digits}:0000 {LISTENING_REST}"
    return [re.compile(form) for form in (listens, *(rf"{address}:{port} {address}:{port} {rest}" for rest in OTHER_RESTS))]


def listening_sockets(code: int, out: object, err: object) -> list[tuple[str, int]] | None:
    """The address, as the kernel writes it, and the port of each listening socket of ``cat /proc/net/tcp /proc/net/tcp6``: exit 0, nothing on standard error
    and exactly the two tables, each its header and then its rows numbered from 0 with every field, else None."""
    if code != 0 or err != "" or not isinstance(out, str) or not out.endswith("\n"):
        return None
    lines = out.removesuffix("\n").split("\n")
    second = SOCKET_TABLES[1][0]
    cut = lines.index(second) if second in lines else len(lines)
    found: list[tuple[str, int]] = []
    for part, (header, digits, width) in zip((lines[:cut], lines[cut:]), SOCKET_TABLES, strict=True):
        forms = socket_rows(digits)
        if not part or part[0] != header:
            return None
        for number, line in enumerate(part[1:]):
            text = line.rstrip(" ")
            fields = text.removeprefix(f"{number:4d}: ")
            row = next((read for form in forms if (read := form.fullmatch(fields)) is not None), None)
            if row is None or int(row["user"]) > LARGEST_USER or line != f"{text:<{width}}" or not text.startswith(f"{number:4d}: "):
                return None
            if row.re is forms[0]:
                found.append((row["address"], int(row["port"], 16)))
    return found


# A topic's ID as Kafka prints it (``Uuid.toString``): the 16 bytes in base64url with no padding, whose last character carries two bits.
TOPIC_ID = r"[A-Za-z0-9_-]{21}[AQgw]"
# The name of a topic's setting and its ``=``, and one setting: its value is one item or a list of them (``cleanup.policy=compact,delete``), none empty. An
# item holds no ``=``, so a comma starts a new setting exactly where a name and ``=`` follow it. An item after the first holds no point, so the name of a
# setting that lost its value (``,retention.ms``) is no item.
SETTING_NAME = r"[a-z][a-z0-9.]*="
SETTING = rf"{SETTING_NAME}[A-Za-z0-9._-]+(?:,[A-Za-z0-9_-]+)*"


def partition_line(topic: str, partition: int, broker: int, eligible: str) -> str:
    """The row that ``kafka-topics --describe`` of Kafka 4.4.0 prints for a partition whose leader and one replica, in sync, is ``broker``, with ``eligible`` as
    the text of both of its lists of eligible leaders."""
    held = f"Leader: {broker}\tReplicas: {broker}\tIsr: {broker}"
    return f"\tTopic: {topic}\tPartition: {partition}\t{held}\tElr: {eligible}\tLastKnownElr: {eligible}"


def topic_summary(code: int, out: object, err: object, topic: str, broker: int) -> tuple[int, dict[str, str]] | None:
    """The partition count and the settings of ``topic``, from a whole ``kafka-topics --describe`` of it on a platform whose one broker is ``broker``: exit 0,
    nothing on standard error, the topic's summary (a topic ID, a count of at least 1, a replication factor of 1 and its settings, each name once) and then
    exactly the text of its partitions from 0 to the count minus 1, in order (``partition_line``), with every list of eligible leaders empty or ``N/A``; else
    None. A topic of more replicas, one that moves and one with no leader are of another platform or in no state that a check passes, so they give None. An
    empty name is refused (``ValueError``)."""
    if not topic:
        raise ValueError("a description is asked of a named topic")
    if code != 0 or err != "" or not isinstance(out, str):
        return None
    head, _, rest = out.partition("\n")
    counts = rf"PartitionCount: (?P<count>{COUNT})\tReplicationFactor: 1"
    found = re.fullmatch(rf"Topic: {re.escape(topic)}\tTopicId: {TOPIC_ID}\t{counts}\tConfigs: (?P<configs>(?:{SETTING}(?:,{SETTING})*)?)", head)
    if found is None or int(found["count"]) < 1 or rest.count("\n") != int(found["count"]):
        return None
    count, items = int(found["count"]), re.split(rf",(?={SETTING_NAME})", found["configs"]) if found["configs"] else []
    settings = keyed((name, value) for name, _, value in (item.partition("=") for item in items))
    predicted = [lines_text([partition_line(topic, number, broker, eligible) for number in range(count)]) for eligible in ("", "N/A")]
    return (count, settings) if settings is not None and rest in predicted else None
