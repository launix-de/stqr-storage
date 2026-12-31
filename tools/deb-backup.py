#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-3.0-only
"""Build the Rust payload, retain dependency notices and emit Debian dependencies."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

stage = Path(sys.argv[1])
arch = sys.argv[2]
target = {"amd64": "x86_64", "arm64": "aarch64"}[arch] + "-unknown-linux-gnu"
cmd = [os.environ.get("CARGO", "cargo"), "build", "--release", "--locked",
       "--manifest-path", "tools/stqr-backup/Cargo.toml",
       "--message-format=json-render-diagnostics"]
if subprocess.check_output(["dpkg", "--print-architecture"], text=True).strip() != arch:
    cmd.extend(["--target", target])

build = subprocess.run(cmd, check=True, stdout=subprocess.PIPE, text=True,
                       env=dict(os.environ, CARGO_PROFILE_RELEASE_STRIP="symbols"))
binary = stage / "usr/bin/stqr-backup"
notices = stage / "usr/share/doc/stqr/third-party/rust"
for line in build.stdout.splitlines():
    item = json.loads(line)
    if item["reason"] != "compiler-artifact":
        continue
    if item["target"]["name"] == "stqr-backup" and item["executable"]:
        shutil.copyfile(item["executable"], binary)
        binary.chmod(0o755)
    if item["package_id"].startswith("registry+"):
        source = Path(item["manifest_path"]).parent
        for path in source.iterdir():
            if path.name.startswith(("LICENSE", "COPYING", "NOTICE")) and path.is_file():
                dest = notices / source.name
                dest.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, dest / path.name)

# Resolve SONAMEs and minimum symbol versions on the build distribution.
# dpkg-shlibdeps requires a source control file in its working directory.
control = stage / "debian/control"
control.parent.mkdir()
control.write_text("Source: stqr\n\nPackage: stqr\nArchitecture: any\n")
output = subprocess.check_output(["dpkg-shlibdeps", "-O", "usr/bin/stqr-backup"],
                                 cwd=stage, text=True, env=dict(os.environ, DEB_HOST_ARCH=arch))
control.unlink()
control.parent.rmdir()
deps = dict(line.split("=", 1) for line in output.splitlines())
print(deps["shlibs:Depends"])
