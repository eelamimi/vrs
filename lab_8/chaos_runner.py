"""Run repeatable process-failure experiments against the Lab 7 Raft cluster."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
from pathlib import Path
import socket
from statistics import mean
import subprocess
import sys
import tempfile
import time


HERE = Path(__file__).resolve().parent
if not __package__:
    sys.path.insert(0, str(HERE.parent))

from lab_7.client import send


NODE_SCRIPT = HERE.parent / "lab_7" / "node.py"
HOST = "127.0.0.1"
POLL_INTERVAL = 0.2
RESTART_PAUSE = 0.6
RETRYABLE = {"not_leader", "leader_changed", "not_ready", "timeout"}
LOG = logging.getLogger(__name__)


class InvariantError(Exception):
    pass


class NodeProc:
    def __init__(self, node_id, port, members_arg, run_dir):
        self.node_id = node_id
        self.address = (HOST, port)
        self.members_arg = members_arg
        self.data_dir = run_dir / "data" / f"node{node_id}"
        self.log_path = run_dir / f"node{node_id}.log"
        self.process = None

    @property
    def alive(self):
        return self.process is not None and self.process.poll() is None

    def start(self):
        if self.alive:
            return
        command = [
            sys.executable, "-u", str(NODE_SCRIPT), str(self.node_id),
            "--addr", f"{HOST}:{self.address[1]}", "--data", str(self.data_dir),
            "--initial-members", self.members_arg, "--peers", self.members_arg,
        ]
        options = {}
        if os.name == "nt":
            options["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        with self.log_path.open("ab") as log:
            self.process = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=log,
                stderr=subprocess.STDOUT, **options,
            )
        LOG.info("started node=%d pid=%d", self.node_id, self.process.pid)

    def kill_hard(self):
        if not self.alive:
            return
        LOG.info("killing node=%d pid=%d", self.node_id, self.process.pid)
        self.process.kill()
        self.process.wait(timeout=5)

    def stop(self):
        if not self.alive:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.kill_hard()

    def status(self, timeout=0.4):
        if not self.alive:
            return None
        reply = send(self.address, {"type": "DUMP"}, timeout=timeout)
        if not reply or reply.get("type") != "DUMP_OK":
            return None
        if reply["node_id"] != self.node_id or Path(reply["data_dir"]) != self.data_dir:
            raise RuntimeError(f"port {self.address[1]} answered for an unexpected node")
        return {key: reply[key] for key in ("state", "term", "commit_index", "members")}


def check_single_leader(statuses):
    leaders = [node_id for node_id, status in statuses.items() if status["state"] == "leader"]
    if len(leaders) > 1:
        raise InvariantError(f"I1: multiple leaders in the stable window: {leaders}")
    return leaders[0] if leaders else None


def check_committed_readable(writes, get):
    for key, value in writes.items():
        reply = get(key)
        if not reply.get("found") or reply.get("value") != value:
            raise InvariantError(f"I2: {key}: expected {value!r}, received {reply!r}")


def check_idempotent(original, repeat):
    for field in ("key", "term", "index"):
        if original[field] != repeat.get(field):
            raise InvariantError(f"I3: repeated PUT changed {field}: {original!r} -> {repeat!r}")
    if repeat.get("duplicate") is not True:
        raise InvariantError(f"I3: repeated PUT was not marked as a duplicate: {repeat!r}")


def check_members_agree(statuses, expected):
    for node_id, status in statuses.items():
        if status["members"] != expected:
            raise InvariantError(
                f"I4: node {node_id} has members {status['members']!r}, expected {expected!r}"
            )


class Cluster:
    def __init__(self, base_port, run_dir, timeout, stable_window):
        self.members = {str(i): f"{HOST}:{base_port + i - 1}" for i in range(1, 4)}
        members_arg = ",".join(f"{i}={addr}" for i, addr in self.members.items())
        self.nodes = {
            i: NodeProc(i, base_port + i - 1, members_arg, run_dir)
            for i in range(1, 4)
        }
        self.timeout = timeout
        self.stable_window = stable_window

    def check_ports(self):
        for node in self.nodes.values():
            with socket.socket() as sock:
                if os.name == "nt":
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                else:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    sock.bind(("0.0.0.0", node.address[1]))
                except OSError as exc:
                    raise RuntimeError(f"cluster port {node.address[1]} is unavailable") from exc

    def ensure_running(self):
        for node in self.nodes.values():
            node.start()

    def statuses(self, expected, deadline):
        statuses = {}
        for node_id in sorted(expected):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            status = self.nodes[node_id].status(min(0.4, remaining))
            if status is not None:
                statuses[node_id] = status
        return statuses

    def wait_until_stable(self, expected):
        deadline = time.monotonic() + self.timeout
        signature = None
        statuses = {}
        while time.monotonic() < deadline:
            statuses = self.statuses(expected, deadline)
            leader_ids = [i for i, status in statuses.items() if status["state"] == "leader"]
            current = None
            if statuses.keys() == expected and leader_ids:
                current = tuple((i, status["state"], status["term"]) for i, status in statuses.items())
            now = time.monotonic()
            if current != signature:
                signature, since = current, now
            elif current is not None and now - since >= self.stable_window:
                leader = check_single_leader(statuses)
                remaining = deadline - now
                if remaining > 0:
                    reply = send(
                        self.nodes[leader].address, {"type": "GET", "key": "__chaos_probe__"},
                        timeout=min(2.0, remaining),
                    )
                    if reply and reply.get("type") == "GET_OK":
                        return leader, statuses
            time.sleep(POLL_INTERVAL)
        exited = {i: self.nodes[i].process.poll() for i in expected if not self.nodes[i].alive}
        raise RuntimeError(f"stabilization timed out, statuses={statuses}, exited={exited}")

    def request(self, message):
        expected = {i for i, node in self.nodes.items() if node.alive}
        deadline = time.monotonic() + self.timeout
        last_reply = None
        while time.monotonic() < deadline:
            statuses = self.statuses(expected, deadline)
            for node_id, status in statuses.items():
                if status["state"] != "leader":
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                last_reply = send(self.nodes[node_id].address, message, timeout=min(2.0, remaining))
                if last_reply:
                    if last_reply.get("type") == f"{message['type']}_OK":
                        return last_reply
                    if last_reply.get("error") not in RETRYABLE:
                        raise RuntimeError(f"{message!r}: {last_reply!r}")
            time.sleep(POLL_INTERVAL)
        raise RuntimeError(f"request timed out: {message!r}, last reply: {last_reply!r}")

    def get(self, key):
        return self.request({"type": "GET", "key": key})


class Workload:
    def __init__(self, cluster, operations):
        self.cluster = cluster
        self.operations = operations
        self.sequence = 0
        self.writes = {}

    def put(self, client_id="chaos"):
        self.sequence += 1
        key = f"key-{self.sequence}"
        value = f"value-{self.sequence}"
        message = {
            "type": "PUT", "client_id": client_id, "req_id": self.sequence,
            "key": key, "value": value,
        }
        reply = self.cluster.request(message)
        self.writes[key] = value
        return message, reply

    def run(self):
        for _ in range(self.operations):
            message, _ = self.put()
            check_committed_readable(
                {message["key"]: message["value"]}, self.cluster.get,
            )

    def verify_retry(self, message, original):
        check_idempotent(original, self.cluster.request(message))
        conflicting = {**message, "value": f"conflicting-{message['value']}"}
        check_idempotent(original, self.cluster.request(conflicting))
        reply = self.cluster.get(message["key"])
        if not reply.get("found") or reply.get("value") != message["value"]:
            raise InvariantError(f"I3: repeated request changed the stored value: {reply!r}")


def steady(cluster, workload, leader):
    workload.run()


def kill_leader(cluster, workload, leader):
    survivors = cluster.nodes.keys() - {leader}
    cluster.nodes[leader].kill_hard()
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=1) as executor:
        load = executor.submit(workload.run)
        new_leader, _ = cluster.wait_until_stable(survivors)
        elapsed = time.monotonic() - started
        load.result()
    LOG.info("failover node=%d -> node=%d in %.3f s", leader, new_leader, elapsed)
    cluster.nodes[leader].start()
    return elapsed


def kill_follower(cluster, workload, leader):
    follower = min(cluster.nodes.keys() - {leader})
    cluster.nodes[follower].kill_hard()
    workload.run()
    time.sleep(RESTART_PAUSE)
    cluster.nodes[follower].start()


def kill_leader_restart(cluster, workload, leader):
    node = cluster.nodes[leader]
    node.kill_hard()
    time.sleep(RESTART_PAUSE)
    node.start()
    workload.run()


def rolling_restart(cluster, workload, leader):
    for node in cluster.nodes.values():
        node.stop()
        time.sleep(RESTART_PAUSE)
        node.start()
        workload.run()
        cluster.wait_until_stable(cluster.nodes.keys())


SCENARIOS = (steady, kill_leader, kill_follower, kill_leader_restart, rolling_restart)


def run_experiments(cluster, workload, iterations, results):
    members = cluster.nodes.keys()
    cluster.check_ports()
    cluster.ensure_running()
    cluster.wait_until_stable(members)
    for iteration in range(1, iterations + 1):
        for scenario in SCENARIOS:
            result = {"iteration": iteration, "scenario": scenario.__name__}
            try:
                cluster.ensure_running()
                workload.run()
                client_id = f"retry-{iteration}-{scenario.__name__}"
                probe, original = workload.put(client_id)
                leader, _ = cluster.wait_until_stable(members)
                elapsed = scenario(cluster, workload, leader)
                if elapsed is not None:
                    result["failover_seconds"] = round(elapsed, 3)
                _, statuses = cluster.wait_until_stable(members)
                check_members_agree(statuses, cluster.members)
                workload.verify_retry(probe, original)
                check_committed_readable(workload.writes, cluster.get)
                result["passed"] = True
                LOG.info("PASS iteration=%d scenario=%s", iteration, scenario.__name__)
            except (InvariantError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
                result.update(passed=False, error=str(exc), invariant=isinstance(exc, InvariantError))
                LOG.exception("FAIL iteration=%d scenario=%s", iteration, scenario.__name__)
            results.append(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=5)
    parser.add_argument("--ops", type=int, default=2, help="PUT/GET pairs per workload phase")
    parser.add_argument("--base-port", type=int, default=9101)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--stable-window", type=float, default=1.0)
    parser.add_argument("--output-dir", type=Path, default=HERE / "chaos_runs")
    args = parser.parse_args()
    if args.iterations < 1 or args.ops < 1 or not 1 <= args.base_port <= 65533:
        parser.error("iterations and ops must be positive, and base port must be in 1..65533")
    if not 0 < args.stable_window < args.timeout < float("inf"):
        parser.error("stable window must be positive and shorter than the finite timeout")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    run_dir = Path(tempfile.mkdtemp(prefix="run-", dir=args.output_dir.resolve()))
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(run_dir / "runner.log", encoding="utf-8")],
    )
    LOG.info("run directory: %s", run_dir)
    cluster = Cluster(args.base_port, run_dir, args.timeout, args.stable_window)
    workload = Workload(cluster, args.ops)
    results = []
    fatal = None
    try:
        run_experiments(cluster, workload, args.iterations, results)
    except (Exception, KeyboardInterrupt) as exc:
        fatal = str(exc) or type(exc).__name__
        LOG.exception("run aborted")
    finally:
        for node in cluster.nodes.values():
            try:
                node.stop()
            except (OSError, subprocess.SubprocessError) as exc:
                fatal = fatal or str(exc)
                LOG.exception("could not stop node %d", node.node_id)

    durations = [item["failover_seconds"] for item in results if "failover_seconds" in item]
    passed = sum(item["passed"] for item in results)
    failed = len(results) - passed
    summary = {
        "iterations": args.iterations, "scenarios_per_iteration": len(SCENARIOS),
        "passed": passed, "failed": failed,
        "invariant_failures": sum(item.get("invariant", False) for item in results),
        "acknowledged_keys": len(workload.writes),
        "failover_seconds_mean": round(mean(durations), 3) if durations else None,
        "failover_seconds_max": max(durations, default=None),
        "fatal_error": fatal,
    }
    LOG.info("SUMMARY %s", json.dumps(summary, ensure_ascii=False))
    errors = [item for item in results if not item["passed"]]
    for item in errors[:5]:
        LOG.error("iteration=%d scenario=%s: %s", item["iteration"], item["scenario"], item["error"])
    return int(bool(failed or fatal))


if __name__ == "__main__":
    sys.exit(main())

