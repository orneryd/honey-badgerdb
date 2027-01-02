#!/usr/bin/env python3
"""Run the single-store NornicDB HA acceptance cases over loopback."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request

class ProbeError(RuntimeError):
    pass


def wait_for(description, probe, seconds=18):
    deadline = time.monotonic() + seconds
    detail = None
    while time.monotonic() < deadline:
        try:
            value = probe()
            if value:
                return value
        except (OSError, ProbeError) as error:
            detail = error
        time.sleep(0.15)
    raise ProbeError(f"{description} timed out; last error: {detail}")


def ports(count):
    with socket.socket() as first:
        sockets = [first] + [socket.socket() for _ in range(count - 1)]
        try:
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            return [sock.getsockname()[1] for sock in sockets]
        finally:
            for sock in sockets[1:]:
                sock.close()


AUTH_VALUE = "Basic " + base64.b64encode(b"admin:native-fixture-lab-password-01").decode()

class Node:
    def __init__(self, binary, directory, number, allocated):
        self.binary = binary
        self.directory = directory
        self.id = f"node-{number}"
        self.http, self.bolt, self.cluster = allocated
        self.address = f"127.0.0.1:{self.cluster}"
        self.process = None
        self.run = 0

    def start(self, settings):
        self.run += 1
        environment = {key: value for key, value in os.environ.items()
                       if not key.startswith(("NORNIC", "NEO4J"))}
        environment.update({
            "NORNICDB_HTTP_ADDRESS": "127.0.0.1",
            "NORNICDB_AUTH": "admin:native-fixture-lab-password-01",
            "NORNICDB_AUTH_JWT_SECRET": "synthetic-native-ha-operator-test-key-012345",
            "NORNICDB_BOLT_ADDRESS": "127.0.0.1",
            "NORNICDB_CLUSTER_NODE_ID": self.id,
            "NORNICDB_CLUSTER_BIND_ADDR": self.address,
            "NORNICDB_CLUSTER_ADVERTISE_ADDR": self.address,
            "NORNICDB_CLUSTER_REPLICATION_SECRET": "local-failover-fixture-only-secret-32",
            "HOME": str(self.directory),
            "NORNICDB_ASYNC_WRITES_ENABLED": "true",
            "NORNICDB_STRICT_DURABILITY": "false",
            "NORNICDB_HEIMDALL_ENABLED": "false",
            "NORNICDB_TELEMETRY_ENABLED": "false",
            "NORNICDB_TELEMETRY_LISTEN": "127.0.0.1:0",
            "NORNICDB_LANGUAGE": "en",
            "NORNICDB_ENCRYPTION_PASSWORD": "local-failover-fixture-storage-password",
            **settings,
        })
        self.directory.mkdir(parents=True, exist_ok=True)
        self.log = self.directory / f"server-{self.run}.log"
        with self.log.open("wb") as log:
            self.process = subprocess.Popen(
                [self.binary, "serve", "--data-dir", str(self.directory / "store"),
                 "--http-port", str(self.http), "--bolt-port", str(self.bolt)],
                cwd=self.directory, env=environment, stdout=log, stderr=subprocess.STDOUT,
            )

    def crash(self):
        if not self.process or self.process.poll() is not None:
            raise ProbeError(f"{self.id} exited before SIGKILL")
        self.process.kill()
        self.process.wait(timeout=5)

    def close(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)

    def query(self, text, parameters=None):
        if not self.process or self.process.poll() is not None:
            raise ProbeError(f"{self.id} is stopped; log: {self.log}")
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.http}/db/nornic/tx/commit",
            json.dumps({"statements": [{"statement": text, "parameters": parameters or {}}]}).encode(),
            {"Content-Type": "application/json", "Authorization": AUTH_VALUE},
        )
        try:
            with urllib.request.urlopen(request, timeout=40) as response:
                result = json.load(response)
        except (OSError, ValueError) as error:
            raise ProbeError(f"{self.id}: {error}") from error
        if result["errors"]:
            raise ProbeError(f"{self.id}: {result['errors']}")
        return [row["row"] for row in result["results"][0]["data"]]

    def write(self, sequence):
        result = self.query("CREATE (p:FailoverProbe {seq: $seq}) RETURN p.seq", {"seq": sequence})
        if result != [[sequence]]:
            raise ProbeError(f"{self.id} returned unexpected acknowledgment {result}")

    def records(self):
        data = self.query("MATCH (p:FailoverProbe) RETURN p.seq")
        values = [row[0] for row in data]
        if len(values) != len(set(values)):
            duplicates = {value: count for value, count in Counter(values).items() if count > 1}
            raise ProbeError(f"{self.id} has duplicate probe records: {duplicates}")
        return set(values)

    def write_behind_enabled(self):
        return "Write-behind buffer: ON" in self.log.read_text()

def node_set(binary, case, count):
    addresses = ports(count * 3)
    return [Node(binary, case / f"node-{i+1}", i+1, addresses[i*3:(i+1)*3])
            for i in range(count)]


def ha_settings(peer, role, sync_mode):
    return {
        "NORNICDB_CLUSTER_MODE": "ha_standby",
        "NORNICDB_CLUSTER_HA_ROLE": role,
        "NORNICDB_CLUSTER_HA_PEER_ADDR": peer.address,
        "NORNICDB_CLUSTER_HA_SYNC_MODE": sync_mode,
        "NORNICDB_CLUSTER_HA_FAILOVER_TIMEOUT": "1s",
        "NORNICDB_CLUSTER_HA_HEARTBEAT_MS": "100",
        "NORNICDB_CLUSTER_HA_WAL_BATCH_TIMEOUT": "5ms",
    }



def admin(node, path, data=None, auth=True):
    headers = {"Content-Type": "application/json"}
    if auth:
        headers["Authorization"] = AUTH_VALUE
    req = urllib.request.Request(f"http://127.0.0.1:{node.http}/admin/replication{path}",
                                 None if data is None else json.dumps(data).encode(), headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, json.load(exc)


def staged(root):
    pointer = json.loads((root / "received.json").read_text())
    return json.loads((root / pointer["Stage"] / "staging.json").read_text())

def wait_for_native_receipt(primary):
    def progress():
        status, body = admin(primary, "")
        if status != 200 or "native_recovery" not in body:
            raise ProbeError(f"native recovery progress unavailable: {status}, {body}")
        return body["native_recovery"]

    target = wait_for("native journal target", lambda: progress()["local_target"])

    def received():
        current = progress()
        return current["ready"] and current["standby_durable"] >= target

    wait_for(f"durable native receipt through {target}", received)


def run(binary, root, mode):
    primary, standby = node_set(binary, root / mode, 2)
    settings = ha_settings(primary, "standby", mode)
    try:
        standby.start(settings)
        primary.start(ha_settings(standby, "primary", mode))
        wait_for("primary startup", lambda: primary.query("RETURN 1"))
        wait_for("standby startup", lambda: standby.query("RETURN 1"))
        path = standby.directory / "store" / "ha-native"
        baseline = wait_for("native checkpoint", lambda: staged(path))
        primary.query("CREATE CONSTRAINT promotion_unique FOR (n:FailoverProbe) REQUIRE n.seq IS UNIQUE")
        for sequence in range(8):
            primary.write(sequence)
        wait_for("standby graph catches up", lambda: standby.records() == set(range(8)))
        wait_for_native_receipt(primary)
        assert all(node.write_behind_enabled() for node in (primary, standby))
        evidence = {"peer": primary.address, "resource": "loopback-fixture-primary",
                    "reference": "fixture-sigkill-and-volume-removal", "powered_off": True}
        unauth, _ = admin(standby, "/promote", evidence, auth=False)
        assert unauth in (401, 403), unauth
        refused, detail = admin(standby, "/promote", evidence)
        assert refused == 409 and "heartbeat" in str(detail), (refused, detail)

        if mode == "async":
            standby.crash()
            primary.write(901)
            primary.crash()
        else:
            standby.process.send_signal(signal.SIGSTOP)
            try:
                with ThreadPoolExecutor(max_workers=1) as tasks:
                    pending = tasks.submit(primary.write, 900)
                    wait_for("unacknowledged quorum write applied on primary", lambda: 900 in primary.records())
                    assert not pending.done(), "quorum acknowledged against a stopped standby"
                    primary.crash()
                    try:
                        pending.result(timeout=10)
                    except ProbeError:
                        pass
                    else:
                        raise AssertionError("quorum write unexpectedly acknowledged")
            finally:
                standby.process.send_signal(signal.SIGCONT)
        (primary.directory / "store").rename(primary.directory / "unavailable")
        if mode == "async":
            standby.start(settings)
            wait_for("standby restarts with retained native stage", lambda: standby.query("RETURN 1"))
        time.sleep(1.3)
        status, detail = admin(standby, "/promote", evidence)
        assert status == 200 and detail["role"] == "primary", (status, detail)
        recovered = standby.records()
        assert set(range(8)) <= recovered <= (set(range(8)) | {900} if mode == "quorum" else set(range(8))), recovered
        assert standby.query("SHOW CONSTRAINTS YIELD name WHERE name = 'promotion_unique' RETURN name") == [["promotion_unique"]]
        if mode == "async":
            try:
                standby.write(7)
            except ProbeError as exc:
                assert "constraint" in str(exc).lower() or "already exists" in str(exc).lower(), str(exc)
            else:
                raise AssertionError("promoted primary accepted duplicate")
        standby.crash()
        standby.start(settings)
        wait_for("promoted server restart", lambda: standby.query("RETURN 1"))
        status, body = admin(standby, "")
        assert status == 200 and body["role"] == "primary", (status, body)
        assert standby.records() == recovered
        assert standby.query("SHOW CONSTRAINTS YIELD name WHERE name = 'promotion_unique' RETURN name") == [["promotion_unique"]]
        (primary.directory / "unavailable").rename(primary.directory / "store")
        primary.start(ha_settings(standby, "standby", mode))
        wait_for("old primary starts read-only", lambda: primary.query("RETURN 1"))
        status, body = admin(primary, "")
        assert status == 200 and body["role"] == "standby", (status, body)
        with ThreadPoolExecutor(max_workers=2) as tasks:
            reseed = tasks.submit(admin, primary, "/reseed", {})
            write = tasks.submit(standby.write, 100)
            status, detail = reseed.result(timeout=35)
            assert status == 200 and detail["role"] == "standby", (status, detail)
            write.result(timeout=35)
        assert primary.query("SHOW CONSTRAINTS YIELD name WHERE name = 'promotion_unique' RETURN name") == [["promotion_unique"]]
        standby.write(101)
        expected = recovered | {100, 101}
        wait_for("old primary catches up after reseed", lambda: primary.records() == expected)
        assert standby.records() == expected, standby.records()

        primary.crash()
        primary.start(ha_settings(standby, "standby", mode))
        wait_for("old primary restarts with authoritative seed", lambda: primary.query("RETURN 1"))
        standby.write(102)
        wait_for("old primary catches up again after restart", lambda: primary.records() == expected | {102})
        assert primary.query("SHOW CONSTRAINTS YIELD name WHERE name = 'promotion_unique' RETURN name") == [["promotion_unique"]]
        return {"mode": mode, "authenticated_promotion": True, "post_checkpoint_constraint": True,
                "durable_promoted_role": True, "acknowledged_writes_survived": 8,
                "former_primary_reseeded_and_caught_up": True, "continued_writes_after_rejoin": 3,
                "divergent_async_tail_excluded": mode == "async",
                "killed_with_quorum_write_awaiting_ack": mode == "quorum"}
    finally:
        standby.close()
        primary.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("root", type=Path)
    opts = parser.parse_args()
    for mode in ("async", "quorum"):
        print(json.dumps(run(opts.binary, opts.root, mode)), flush=True)
