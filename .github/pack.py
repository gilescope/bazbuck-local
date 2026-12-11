#!/usr/bin/env python3
"""Pack one target's release archive, byte-for-byte reproducibly.

usage: pack.py TARGET OUT_DIR   (SOURCE_DATE_EPOCH sets every timestamp)

Writes OUT_DIR/bazbuck-local-vVERSION-TARGET.{tar.gz,zip}: a .zip for Windows,
a .tar.gz elsewhere. Entries are sorted, owned by 0:0, and stamped with
SOURCE_DATE_EPOCH, so the same binary always gives the same archive.
"""

import gzip
import io
import os
import re
import sys
import tarfile
import time
import zipfile
from pathlib import Path

NAME = "bazbuck-local"
DOCS = ["LICENSE-APACHE", "LICENSE-MIT", "README.md"]


def main() -> None:
    target, out = sys.argv[1], Path(sys.argv[2])
    epoch = int(os.environ["SOURCE_DATE_EPOCH"])
    version = re.search(r'^version = "(.+)"', Path("Cargo.toml").read_text(), re.M)[1]
    windows = "windows" in target
    exe = NAME + (".exe" if windows else "")
    stem = f"{NAME}-v{version}-{target}"
    files = sorted(
        [(exe, Path("target", target, "release", exe), 0o755)]
        + [(d, Path(d), 0o644) for d in DOCS]
    )
    out.mkdir(parents=True, exist_ok=True)
    if windows:
        path = out / f"{stem}.zip"
        stamp = time.gmtime(max(epoch, 315532800))[:6]  # zip dates start in 1980
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            for name, src, mode in files:
                info = zipfile.ZipInfo(f"{stem}/{name}", stamp)
                info.external_attr = (0o100000 | mode) << 16
                info.compress_type = zipfile.ZIP_DEFLATED
                z.writestr(info, src.read_bytes())
    else:
        path = out / f"{stem}.tar.gz"
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w", format=tarfile.PAX_FORMAT) as t:
            for name, src, mode in files:
                data = src.read_bytes()
                info = tarfile.TarInfo(f"{stem}/{name}")
                info.size, info.mode, info.mtime = len(data), mode, epoch
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                t.addfile(info, io.BytesIO(data))
        with open(path, "wb") as f, gzip.GzipFile(fileobj=f, mode="wb", mtime=0) as g:
            g.write(buf.getvalue())
    print(path)


if __name__ == "__main__":
    main()
