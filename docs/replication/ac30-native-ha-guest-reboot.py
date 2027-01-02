"""Run native HA recovery across a disposable Linux guest reboot or container kill."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import time

fixture_path = Path(__file__).with_name("ac30-native-ha-fixture.py")
spec = importlib.util.spec_from_file_location("ha_fixture", fixture_path)
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


def configuration(node):
    return [node.http, node.bolt, node.cluster]


def instance_id(reset):
    if reset == "container":
        return os.uname().nodename
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def prepare(binary, root, reset):
    records = {}
    pairs = {}
    try:
        for mode in ("async", "quorum"):
            # Allocate four disjoint listeners while each pair is already running.
            primary, standby = fixture.node_set(binary, root / mode, 2)
            pairs[mode] = (primary, standby)
            records[mode] = [configuration(primary), configuration(standby)]
            standby.start(fixture.ha_settings(primary, "standby", mode))
            primary.start(fixture.ha_settings(standby, "primary", mode))
            fixture.wait_for(f"{mode} primary startup", lambda: primary.query("RETURN 1"))
            fixture.wait_for(f"{mode} standby startup", lambda: standby.query("RETURN 1"))
        with (root / "driver.json").open("x") as driver:
            json.dump({"instance": instance_id(reset), "reset": reset, "ports": records}, driver)
            driver.flush()
            os.fsync(driver.fileno())
        parent = os.open(root, os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
        # Persist harness metadata before the workload. The controller does
        # not request any filesystem sync after observing acknowledgements.
        for mode, (primary, standby) in pairs.items():
            archive = standby.directory / "store" / "ha-native"
            fixture.wait_for(f"{mode} baseline archive", lambda: fixture.staged(archive))
            primary.query("CREATE CONSTRAINT guest_unique FOR (n:FailoverProbe) REQUIRE n.seq IS UNIQUE")
            assert all(node.write_behind_enabled() for node in (primary, standby))
            for number in range(8):
                primary.write(number)
                print(json.dumps({"mode": mode, "ack": number}), flush=True)
            fixture.wait_for_native_receipt(primary)
        print(json.dumps({"armed": True, "instance": instance_id(reset)}), flush=True)
        # The external controller must reset the guest without a shutdown.
        while True:
            time.sleep(1)
    finally:
        for primary, standby in reversed(list(pairs.values())):
            primary.close()
            standby.close()


def recover(binary, root, reset):
    driver = json.loads((root / "driver.json").read_text())
    assert driver["reset"] == reset and instance_id(reset) != driver["instance"], "the original instance is still running"
    for mode, configured in driver["ports"].items():
        primary, standby = (
            fixture.Node(binary, root / mode / f"node-{index}", index, ports)
            for index, ports in enumerate(configured, 1)
        )
        # The former primary is deliberately unavailable throughout recovery.
        (primary.directory / "store").rename(primary.directory / "unavailable")
        standby.start(fixture.ha_settings(primary, "standby", mode))
        try:
            fixture.wait_for(f"{mode} standby reboot", lambda: standby.query("RETURN 1"))
            evidence = {"peer": primary.address, "resource": "disposable-linux-test-instance",
                        "reference": reset + "-and-primary-store-removed", "powered_off": True}
            status, reply = fixture.admin(standby, "/promote", evidence)
            assert status == 200 and reply["role"] == "primary", (status, reply)
            assert standby.records() == set(range(8))
            assert standby.query(
                "SHOW CONSTRAINTS YIELD name WHERE name = 'guest_unique' RETURN name"
            ) == [["guest_unique"]]
            print(json.dumps({"mode": mode, "reset": reset, "instance_changed": True,
                              "graph_writes_recovered": 8, "post_checkpoint_constraint": True,
                              "primary_volume_available": False}), flush=True)
        finally:
            standby.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("prepare", "recover"))
    parser.add_argument("binary", type=lambda path: str(Path(path).resolve()))
    parser.add_argument("directory", type=lambda path: Path(path).resolve())
    parser.add_argument("--reset", choices=("guest-reboot", "container"), default="guest-reboot")
    options = parser.parse_args()
    {"prepare": prepare, "recover": recover}[options.phase](options.binary, options.directory, options.reset)
