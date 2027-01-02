"""Kill a strict NornicDB server under concurrent writes and verify recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
from pathlib import Path
import threading

spec = importlib.util.spec_from_file_location(
    "failover", Path(__file__).with_name("check-server-failover.py")
)
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


def run(binary, root):
    node, = fixture.node_set(binary, root, 1)
    settings = {"NORNICDB_CLUSTER_MODE": "standalone", "NORNICDB_STRICT_DURABILITY": "true"}
    acknowledged = set()
    lock = threading.Lock()
    ready_to_kill = threading.Event()
    stopping = threading.Event()

    def write(writer):
        for index in range(1, 501):
            if stopping.is_set():
                return
            key = writer * 1000 + index
            try:
                node.write(key)
            except fixture.ProbeError:
                if stopping.is_set() or node.process.poll() is not None:
                    return
                raise
            with lock:
                acknowledged.add(key)
                if len(acknowledged) >= 24:
                    ready_to_kill.set()

    try:
        node.start(settings)
        fixture.wait_for("strict server startup", lambda: node.query("RETURN 1") == [[1]])
        assert "Write-behind buffer: OFF" in node.log.read_text(), node.log
        with ThreadPoolExecutor(max_workers=8) as pool:
            jobs = [pool.submit(write, writer) for writer in range(8)]
            if not ready_to_kill.wait(timeout=12):
                stopping.set()
                for job in jobs:
                    job.result()
                raise fixture.ProbeError("fewer than 24 strict acknowledgements")
            stopping.set()
            node.crash()
            for job in jobs:
                job.result()
        node.start(settings)
        fixture.wait_for("strict server restart", lambda: node.query("RETURN 1") == [[1]])
        recovered = node.records()
        assert acknowledged <= recovered, sorted(acknowledged - recovered)
        return {"strict_durability": True, "write_behind_active": False,
                "concurrent_clients": 8, "signal": "SIGKILL",
                "acknowledgements_recovered": len(acknowledged)}
    finally:
        stopping.set()
        node.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=lambda path: str(Path(path).resolve()))
    parser.add_argument("directory", type=lambda path: Path(path).resolve())
    args = parser.parse_args()
    if args.directory.exists() and any(args.directory.iterdir()):
        parser.error("use a fresh disposable directory")
    print(json.dumps(run(args.binary, args.directory)))
