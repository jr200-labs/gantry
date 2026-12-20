#!/usr/bin/env python3
"""Keep the Bazel installers and Bzlmod lockfile in sync with .bazelversion."""

from pathlib import Path
import re
import subprocess
import tempfile
from urllib.request import urlopen

version = Path(".bazelversion").read_text().strip()
if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
    raise SystemExit(f"Expected a stable Bazel release, got {version!r}")

checksums = []
for architecture in ("x86_64", "arm64"):
    asset = f"bazel-{version}-linux-{architecture}"
    url = f"https://releases.bazel.build/{version}/release/{asset}.sha256"
    with urlopen(url, timeout=30) as response:
        checksum, filename = response.read(1024).decode().split()
    if not re.fullmatch(r"[0-9a-f]{64}", checksum) or filename != asset:
        raise SystemExit(f"Invalid Bazel checksum file for {asset}")
    checksums.append(f"{checksum}  {filename}\n")

Path(".bazel-checksums").write_text("".join(checksums))
with tempfile.TemporaryDirectory(prefix="renovate-bazel-") as tmp:
    bazel = Path(tmp) / "bazel"
    subprocess.run(["bash", ".shared/install-ci-bazel.sh", str(bazel)], check=True)
    subprocess.run(
        [str(bazel), "--batch", "mod", "deps", "--lockfile_mode=update"],
        check=True,
    )
