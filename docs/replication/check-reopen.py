#!/usr/bin/env python3
"""Compare synced journal reopen and replay using two NornicDB test binaries."""

import itertools
import os
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile
import time


def write_then_kill(binary, environment):
    with tempfile.TemporaryFile() as log:
        with subprocess.Popen(
            [binary, "-test.run=^TestEmbeddedJournalCrashFixture$", "-test.timeout=30s"],
            env={**environment, "HBDB_HANDOFF_ACTION": "write"},
            stdout=subprocess.PIPE,
            stderr=log,
        ) as writer:
            deadline = time.monotonic() + 25
            observed = b""
            try:
                with selectors.DefaultSelector() as selector:
                    selector.register(writer.stdout, selectors.EVENT_READ)
                    while b"HBDB_HANDOFF_SYNCED\n" not in observed:
                        if not selector.select(max(0, deadline - time.monotonic())):
                            raise RuntimeError("writer did not sync its journal within 25 seconds")
                        output = os.read(writer.stdout.fileno(), 4096)
                        if not output:
                            raise RuntimeError("writer exited before its journal was synced")
                        observed += output
            except RuntimeError as error:
                log.seek(0)
                raise RuntimeError(f"{error}\n{observed.decode()}{log.read().decode()}") from error
            finally:
                if writer.poll() is None:
                    writer.kill()
                writer.wait(timeout=5)
            if writer.returncode != -9:
                raise RuntimeError(f"expected SIGKILL, writer returned {writer.returncode}")


def main():
    baseline, candidate = (str(Path(argument).resolve()) for argument in sys.argv[1:])
    binary = {"baseline": baseline, "candidate": candidate}
    for encrypted, writer, reader in itertools.product(
        ("0", "1"), binary, binary
    ):
        with tempfile.TemporaryDirectory(prefix="hbdb-journal-reopen-") as wal:
            environment = {
                **os.environ,
                "HBDB_HANDOFF_WAL": wal,
                "HBDB_HANDOFF_ENCRYPTED": encrypted,
            }
            write_then_kill(binary[writer], environment)
            subprocess.run(
                [binary[reader], "-test.run=^TestEmbeddedJournalCrashFixture$", "-test.timeout=30s"],
                env={**environment, "HBDB_HANDOFF_ACTION": "read"},
                check=True,
                timeout=35,
            )
            print(f"encrypted={encrypted} {writer} -> {reader}: synced 137 records, killed, recovered and replayed", flush=True)


if __name__ == "__main__":
    main()
