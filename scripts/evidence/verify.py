"""Verify an evidence export on the owner's computer and sign its receipt.

Run from the repository root on the owner's computer: ``make evidence-verify``. It unpacks the archive into a new
readback folder, checks the complete file list and every hash against the manifest and, only when all agree, writes
``export/receipt.json`` and signs it with the owner's verifier key. The receipt binds the run ID, the commit and the
manifest's hash. The key's path comes from ``EVIDENCE_VERIFIER_KEY`` in ``.env`` and the key never leaves the owner's computer.
"""

from __future__ import annotations

import gzip
import io
import json
import shutil
import sys
import tarfile
import zlib
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from scripts.evidence.manifest import archive_problems, kept_reasons, manifest_problems, manifest_sha256, readback_problems
from scripts.evidence.receipt import NAMESPACE, SIGNATURE_TIMEOUT_SECONDS
from scripts.held_output import advise, show, show_advice
from scripts.infra.state_bootstrap import DEFAULT_BINDING, RunBinding
from scripts.infra.terraform_wrapper import WrapperError, load_run
from scripts.ingestion.closed import QuietParser
from scripts.ingestion.notice import Problem, Refusal
from scripts.ingestion.output_file import replace_owned_file
from scripts.operator_output import operator_command, show_error
from scripts.process import run_command
from scripts.project_config import ROOT, ConfigurationError, load_configuration

# The file in the run's folder that keeps one code for each problem kind of a refused verification.
PROBLEMS_FILE = "verify_problems.txt"
# The two zero blocks that end a tar archive.
ARCHIVE_END = bytes(2 * tarfile.BLOCKSIZE)


def invalidate_receipt(folder: Path) -> None:
    """Remove any earlier receipt and its signature. Every verification starts here, so none that stops early leaves a receipt that passes."""
    receipt = folder / "export" / "receipt.json"
    receipt.unlink(missing_ok=True)
    receipt.with_name("receipt.json.sig").unlink(missing_ok=True)


def export_problem(folder: Path) -> str | None:
    """Remove the earlier receipt, then say why there is nothing to verify, or None when the export is there."""
    invalidate_receipt(folder)
    if not (folder / "export" / "manifest.json").is_file() or not (folder / "export" / "evidence.tar.gz").is_file():
        return "no export to verify: run make evidence-export first"
    return None


def verify_export(folder: Path, run: RunBinding, sign: Callable[[Path], bool]) -> list[Problem]:
    """Check the export in ``folder`` and write its signed receipt, or return each reason it was not written.

    Any earlier receipt is removed first, so a failed verification never leaves a receipt that passes.
    """
    export = folder / "export"
    receipt = export / "receipt.json"
    invalidate_receipt(folder)
    try:
        manifest = json.loads((export / "manifest.json").read_text())
    except (OSError, ValueError) as error:
        return [Problem(Refusal.EXPORT_MANIFEST_UNREADABLE, f"the export's manifest cannot be read as JSON ({type(error).__name__})")]
    problems: list[Problem] = [*manifest_problems(manifest)]
    if manifest.get("run_id") != run.run_id or manifest.get("commit") != run.commit:
        problems.append(Problem(Refusal.EXPORT_MANIFEST_OTHER_RUN, "the manifest belongs to another run or commit"))
    if problems:
        return problems
    partial = folder / "readback.partial"
    shutil.rmtree(partial, ignore_errors=True)
    unreadable = [Problem(Refusal.EXPORT_ARCHIVE_UNREADABLE, "the archive cannot be read")]
    try:
        content = gzip.decompress((export / "evidence.tar.gz").read_bytes())
        with tarfile.open(fileobj=io.BytesIO(content), mode="r:") as archive:
            members = archive.getmembers()
            if content[archive.offset : archive.offset + len(ARCHIVE_END)] != ARCHIVE_END:
                return unreadable
            odd = [member.name for member in members if not member.isfile()]
            problems = [Problem(Refusal.ARCHIVE_MEMBER_NOT_FILE, f"archive member is not a regular file: {name}") for name in odd]
            problems += archive_problems(manifest, [member.name for member in members])
            if problems:
                return problems
            partial.mkdir()
            archive.extractall(partial, filter="data")
    except tarfile.TarError, OSError, EOFError, zlib.error:
        shutil.rmtree(partial, ignore_errors=True)
        return unreadable
    problems = readback_problems(manifest, partial)
    if problems:
        shutil.rmtree(partial)
        return problems
    readback = folder / "readback"
    shutil.rmtree(readback, ignore_errors=True)
    partial.replace(readback)
    record = {"run_id": run.run_id, "commit": run.commit, "manifest_sha256": manifest_sha256(manifest), "files": len(manifest["files"])}
    text = json.dumps(record | {"verified_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}, indent=2) + "\n"
    replace_owned_file(receipt, text, state_root=export, mode=0o644)
    if not sign(receipt):
        receipt.unlink()
        receipt.with_name("receipt.json.sig").unlink(missing_ok=True)
        return [Problem(Refusal.EXPORT_RECEIPT_UNSIGNED, "the receipt could not be signed")]
    return []


@operator_command
def main() -> int:
    """Check the readback, sign the receipt and return a non-zero code when the readback is incomplete or the signing fails."""
    parser = QuietParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING, help="the run binding file; the default is runs/run_binding.json")
    try:
        run = load_run(parser.parse_args().binding)
    except WrapperError as error:
        show_error(error)
        return 1
    folder = ROOT / "runs" / run.run_id
    invalidate_receipt(folder)
    try:
        key = load_configuration().get("EVIDENCE_VERIFIER_KEY", "")
    except ConfigurationError as error:
        show_error(error)
        return 1
    missing = export_problem(folder)
    if missing:
        return show_advice(missing)
    if not key or not Path(key).expanduser().is_file():
        advise(".env: EVIDENCE_VERIFIER_KEY does not name the owner's verifier key file\n")
        return 1

    def sign(receipt: Path) -> bool:
        arguments = ["-Y", "sign", "-f", str(Path(key).expanduser()), "-n", NAMESPACE, str(receipt)]
        return run_command("ssh-keygen", arguments, timeout=SIGNATURE_TIMEOUT_SECONDS).returncode == 0

    try:
        problems = verify_export(folder, run, sign)
    except OSError as error:
        problems = [Problem(Refusal.EXPORT_FILE_UNREADABLE, f"a file of the export or of its readback cannot be read or written ({type(error).__name__})")]
    if problems:
        return show("export_not_verified" if kept_reasons(folder, PROBLEMS_FILE, problems) else "export_not_verified_unkept")
    sys.stdout.write(f"run {run.run_id}: the export is complete and verified; signed receipt written\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
