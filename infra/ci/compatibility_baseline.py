"""Verify pinned compatibility JARs and preserve them in the trusted Maven cache."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import tempfile


MANIFEST = Path("testing/ratchet-version-compatibility/published.sha256")


def read_manifest(manifest, *, extension="jar"):
    release_file = re.compile(
        r"run/ratchet/([a-z0-9-]+)/([0-9]+(?:\.[0-9]+)+)/\1-\2\." + re.escape(extension)
    )
    entries = {}
    for line in manifest.read_text().splitlines():
        fields = line.split()
        if len(fields) != 2:
            raise ValueError(f"Invalid compatibility digest entry: {line}")
        digest, relative = fields
        if not re.fullmatch(r"[0-9a-f]{64}", digest) or not release_file.fullmatch(relative):
            raise ValueError(f"Invalid compatibility {extension.upper()} pin: {line}")
        path = Path(relative)
        if path in entries:
            raise ValueError(f"Duplicate compatibility {extension.upper()} pin: {path}")
        entries[path] = digest
    if not entries:
        raise ValueError("The compatibility digest manifest is empty")
    return entries


def verify(repository, entries, *, require_all):
    missing = []
    for relative, expected in entries.items():
        path = repository / relative
        if any((repository / part).is_symlink() for part in (relative, *relative.parents)):
            raise ValueError(f"Symbolic link in compatibility JAR path: {relative}")
        if not path.exists():
            missing.append(relative)
            continue
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"Compatibility JAR digest mismatch: {relative}")
        print(f"{relative}: OK")
    if missing and require_all:
        raise ValueError("Missing compatibility JARs: " + ", ".join(map(str, missing)))
    return not missing


def prune(repository, entries):
    verify(repository, entries, require_all=True)
    # Keep the staging directory outside the shared cache and on the same filesystem.
    with tempfile.TemporaryDirectory(dir=repository.parent, prefix="ratchet-baseline-") as staging:
        stash = Path(staging)
        for relative in entries:
            staged = stash / relative
            staged.parent.mkdir(parents=True, exist_ok=True)
            (repository / relative).rename(staged)
        shutil.rmtree(repository / "run/ratchet")
        for relative in entries:
            target = repository / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            (stash / relative).rename(target)
        verify(repository, entries, require_all=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("prepare", "check", "verify", "prune"))
    operation = parser.parse_args().operation
    repository = Path.home() / ".m2/repository"
    try:
        entries = read_manifest(MANIFEST)
        if operation == "prune":
            prune(repository, entries)
            return
        complete = verify(repository, entries, require_all=operation == "verify")
        if operation == "prepare":
            with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
                print(f"complete={str(complete).lower()}", file=output)
                print("jars<<EOF", file=output)
                for path in entries:
                    print(f"~/.m2/repository/{path}", file=output)
                print("EOF", file=output)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
