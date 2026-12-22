"""Repeat the cursor-name study with one query-text write marked in PostgreSQL."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bench.ingestion.otlp_timed_sync import run
from bench.shared.cli import positive_int


# PostgreSQL REL_14_19, contrib/pg_stat_statements/pg_stat_statements.c.
SOURCE_SHA256 = "1cd6b3f4177cc531d57e4c265287692b9b446a4af41e71546d94eb9766fea5d9"

# Mark just the query bytes. The NUL terminator, file open/close and hash
# table operations are deliberately outside this interval.
WRITE = "pg_pwrite(fd, query, query_len, off)"
WRAPPER = """
#include "utils/wait_event.h"
static ssize_t
marked_query_write(int fd, const char *query, int query_len, off_t off)
{
    ssize_t written;
    pgstat_report_wait_start(PG_WAIT_EXTENSION);
    written = pg_pwrite(fd, query, query_len, off);
    pgstat_report_wait_end();
    return written;
}
"""


def marked_source(source):
    if hashlib.sha256(source).hexdigest() != SOURCE_SHA256:
        raise ValueError("Expected the PostgreSQL 14.19 pg_stat_statements.c source")
    original = source.decode()
    return original.replace(WRITE, "marked_query_write(fd, query, query_len, off)").replace(
        "PG_MODULE_MAGIC;", "PG_MODULE_MAGIC;\n" + WRAPPER)


def private_postgres(root, source):
    """Relocate the Homebrew binaries so $libdir resolves inside the temporary tree."""
    def config(key, tool="pg_config"):
        return subprocess.check_output([tool, "--" + key], text=True).strip()

    if not config("version").startswith("PostgreSQL 14.19 "):
        raise RuntimeError("Use the macOS PostgreSQL 14.19 build for this probe")
    bindir, libdir, share = (Path(config(k)) for k in ("bindir", "pkglibdir", "sharedir"))
    prefix = Path(os.path.commonpath([bindir, libdir, share]))
    private_bin = root / bindir.relative_to(prefix)
    private_lib = root / libdir.relative_to(prefix)
    private_bin.mkdir(parents=True)
    private_lib.mkdir(parents=True)
    for name in ("pg_config", "initdb", "pg_ctl", "postgres"):
        shutil.copy2(bindir / name, private_bin / name)
    if Path(config("pkglibdir", private_bin / "pg_config")) != private_lib:
        raise RuntimeError("PostgreSQL could not locate the temporary extension directory")
    private_share = root / share.relative_to(prefix)
    private_share.parent.mkdir(parents=True, exist_ok=True)
    private_share.symlink_to(share)
    for lib in libdir.glob("*.so"):
        if lib.name != "pg_stat_statements.so":
            (private_lib / lib.name).symlink_to(lib)

    # Bind server symbols (notably hash_search) to postgres rather than libc.
    subprocess.run(["clang", "-O2", "-fno-strict-aliasing", "-fwrapv", "-bundle",
                    "-bundle_loader", private_bin / "postgres", "-I" + config("includedir-server"),
                    "-o", private_lib / "pg_stat_statements.so", "-x", "c", "-"],
                   input=marked_source(source.read_bytes()), text=True, check=True)
    return private_bin


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="unmodified REL_14_19 pg_stat_statements.c")
    parser.add_argument("--pairs", type=positive_int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="pgss-write-") as tmp:
        binaries = private_postgres(Path(tmp).resolve(), args.source)
        with patch.dict(os.environ, PATH=f"{binaries}{os.pathsep}{os.environ['PATH']}"):
            report = run(args.pairs, close_lead_ms=180, compare_close_names=True)
    report["query_write_marker"] = SOURCE_SHA256
    with gzip.open(args.output, "wt", encoding="utf-8") as stream:
        json.dump(report, stream, separators=(",", ":"))
