#!/usr/bin/env python3
"""Drive loopback-only NornicDB server processes through crash/rejoin tests."""

import argparse
from collections import Counter
import concurrent.futures
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import threading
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
                 "--http-port", str(self.http), "--bolt-port", str(self.bolt), "--no-auth"],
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
            {"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=1.5) as response:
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

    def leader_term(self):
        matches = []
        for line in self.log.read_text().splitlines():
            if "became leader" not in line.lower():
                continue
            term = re.search(r"term\D+(\d+)", line, flags=re.IGNORECASE)
            if term:
                matches.append(term[1])
        return int(matches[-1]) if matches else 0


def node_set(binary, case, count):
    addresses = ports(count * 3)
    return [Node(binary, case / f"node-{i+1}", i+1, addresses[i*3:(i+1)*3])
            for i in range(count)]


def raft_settings(mode, nodes, node, bootstrap=True, extras=None):
    return {
        "NORNICDB_CLUSTER_MODE": mode,
        "NORNICDB_CLUSTER_RAFT_BOOTSTRAP": str(bootstrap).lower(),
        "NORNICDB_CLUSTER_RAFT_PEERS": ",".join(
            f"{peer.id}:{peer.address}" for peer in nodes if node != peer
        ),
        "NORNICDB_CLUSTER_RAFT_ELECTION_TIMEOUT": "800ms",
        "NORNICDB_CLUSTER_RAFT_HEARTBEAT_TIMEOUT": "90ms",
        **(extras or {}),
    }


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


def check_data(node, expected, phase):
    actual = node.records()
    missing = expected - actual
    if missing:
        raise ProbeError(f"{phase} {node.id}: missing {len(missing)}/{len(expected)} "
                         f"required records: {sorted(missing)[:12]}")
    return True


def crash_under_writes(node, sequence):
    """Abort while a writer thread is using the normal client endpoint."""
    accepted = set()
    first_ack = threading.Event()
    stop = threading.Event()

    def write_loop():
        for index in range(sequence, sequence + 1000):
            if stop.is_set():
                return
            try:
                node.write(index)
            except ProbeError:
                if stop.is_set() or node.process.poll() is not None:
                    return
                continue
            accepted.add(index)
            first_ack.set()

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(write_loop)
        if not first_ack.wait(timeout=6):
            stop.set()
            raise ProbeError("no valid client acknowledgement under write load")
        try:
            time.sleep(0.15)
            node.crash()
        finally:
            stop.set()
        job.result(timeout=4)
    return accepted


def execute(binary, case, mode):
    count = {"standalone": 1, "ha_async": 2, "ha_quorum": 2,
             "raft": 3, "multi_region": 4, "multi_region_remote_raft": 6}[mode]
    wire_mode = "multi_region" if mode.startswith("multi_region") else mode
    nodes = node_set(binary, case, count)
    if mode.startswith("ha_"):
        sync_mode = mode.removeprefix("ha_")
        settings = [ha_settings(nodes[1], "primary", sync_mode),
                    ha_settings(nodes[0], "standby", sync_mode)]
    elif wire_mode in ("raft", "multi_region"):
        voters = nodes[:3]
        settings = [raft_settings(wire_mode, voters, n, bootstrap=(n == nodes[0]),
                                  extras={"NORNICDB_CLUSTER_REGION_ID": "local"} if wire_mode == "multi_region" else None)
                    for n in voters]
        if wire_mode == "multi_region":
            remote = nodes[3:]
            for config in settings:
                config["NORNICDB_CLUSTER_REMOTE_REGIONS"] = ",".join(
                    f"remote:{peer.address}" for peer in remote
                )
            for peer in remote:
                config = raft_settings(wire_mode, remote, peer, bootstrap=(peer == remote[0]),
                                       extras={"NORNICDB_CLUSTER_REGION_ID": "remote"})
                if len(remote) > 1:
                    config["NORNICDB_CLUSTER_REMOTE_REGIONS"] = ",".join(
                        f"local:{voter.address}" for voter in voters
                    )
                settings.append(config)
    else:
        settings = [{"NORNICDB_CLUSTER_MODE": "standalone"}]

    result = {"mode": mode, "case": str(case), "checks": []}
    try:
        if mode == "multi_region_remote_raft":
            # Exercise coordinator rotation by putting the known destination
            # leader last. All local voters use that same ordered address list.
            for node, config in zip(nodes[3:], settings[3:]):
                node.start(config)
            remote_leader = wait_for("destination region election", lambda: max(nodes[3:], key=Node.leader_term)
                                     if max(n.leader_term() for n in nodes[3:]) else None)
            order = [n for n in nodes[3:] if n != remote_leader] + [remote_leader]
            result["chosen_destination_leader"] = remote_leader.id
            result["first_destination_coordinator"] = order[0].id
            for config in settings[:3]:
                config["NORNICDB_CLUSTER_REMOTE_REGIONS"] = ",".join(f"remote:{n.address}" for n in order)
            for node, config in zip(nodes[:3], settings[:3]):
                node.start(config)
        else:
            for node, config in zip(nodes, settings):
                node.start(config)
        for node in nodes:
            wait_for(f"{node.id} HTTP startup", lambda: node.query("RETURN 1"))
            if not node.write_behind_enabled():
                raise ProbeError(f"{node.id} did not start with write-behind enabled")
        result["checks"].append("write-behind enabled on every server")


        source = nodes[0]
        if wire_mode in ("raft", "multi_region"):
            source = wait_for("elected leader", lambda: max(nodes[:3], key=Node.leader_term)
                              if max(n.leader_term() for n in nodes[:3]) else None)
        expected = set(range(12))
        for sequence in range(12):
            # CREATE can commit before an HTTP transport error is observed.
            # Send each ID once so duplicates implicate the server path.
            source.write(sequence)
        for node in nodes:
            wait_for("initial peer replay", lambda: check_data(node, expected, "initial replay"))
        result["checks"].append("initial convergence")
        accepted = crash_under_writes(source, 100)
        result["checks"].append(f"SIGKILL {source.id}; {len(accepted)} client acknowledgments under load")
        result["acknowledged_during_load"] = sorted(accepted)
        expected |= accepted

        if mode == "standalone":
            source.start(settings[0])
            wait_for("standalone restart", lambda: check_data(source, expected, "restart"))
            if not source.write_behind_enabled():
                raise ProbeError("write-behind disabled after restart")
            result["checks"].append("acknowledged writes after restart")
            return result

        survivors = [node for node in nodes[:3] if node != source]
        if mode.startswith("ha_"):
            standby = survivors[0]
            visible = standby.records()
            result["standby_missing_before_promotion"] = sorted(expected - visible)
            if expected <= visible:
                result["checks"].append("all acknowledged writes readable on standby after primary loss")

            def promotion():
                log = standby.log.read_text().lower()
                if "auto-failover refused" in log:
                    raise ProbeError("HA promotion refused: primary data and schema have not been verified")
                return standby if "auto-failover completed" in log else None

            promoted = wait_for("HA promotion", promotion, seconds=5)
        else:
            promoted = wait_for("replacement leader", lambda: max(survivors, key=Node.leader_term)
                                if max(n.leader_term() for n in survivors) else None)
        missing_before_write = expected - promoted.records()
        if missing_before_write:
            result["checks"].append(f"{len(missing_before_write)} acknowledgments not yet visible before a new-term write")
        promoted.write(2000)
        expected.add(2000)
        wait_for("acknowledgment retention", lambda: check_data(promoted, expected, "failover"))
        result["checks"].append("acknowledged writes on new leader")
        for sequence in range(2001, 2005):
            promoted.write(sequence)
            expected.add(sequence)

        config = dict(settings[nodes.index(source)])
        if mode.startswith("ha_"):
            config = ha_settings(promoted, "standby", mode.removeprefix("ha_"))
        else:
            config["NORNICDB_CLUSTER_RAFT_BOOTSTRAP"] = "false"
        source.start(config)
        wait_for("rejoined server write-behind startup", source.write_behind_enabled)
        for node in nodes:
            wait_for("rejoin/catch-up", lambda: check_data(node, expected, "rejoined"))
        result["rejoined"] = source.id
        result["post_failover_markers"] = sorted(expected & set(range(2000, 2005)))
        result["checks"].append("rejoin and catch-up")
    except ProbeError as error:
        result["error"] = str(error)
    finally:
        for node in nodes:
            node.close()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("modes", nargs="*", default=["standalone", "ha_async", "ha_quorum", "raft", "multi_region"])
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        parser.error("output directory must be empty")
    failures = 0
    for mode in args.modes:
        case = execute(str(args.binary.resolve()), output / mode, mode)
        print(json.dumps(case), flush=True)
        failures += "error" in case
    return bool(failures)


if __name__ == "__main__":
    sys.exit(main())
