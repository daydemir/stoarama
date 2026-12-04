import hashlib
import http.client
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import stoarama_pull as pull

TOKEN = "relay-token-0123456789"


def snapshot(root):
    return sorted((str(p.relative_to(root)), p.lstat().st_size, p.lstat().st_ino,
                   hashlib.sha256(p.read_bytes()).hexdigest() if p.is_file() and not p.is_symlink() else None)
                  for p in Path(root).rglob("*"))


class DeliveryServeTestCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.clips = self.root / "clips"
        self.state = self.root / "state"
        self.clips.mkdir()
        self.state.mkdir()
        self.cfg = SimpleNamespace(output_dir=self.clips, state_dir=self.state, api_base="https://api.invalid/api/v1", api_key="k")
        self.body = b"0123456789" * 1000
        self.sha = hashlib.sha256(self.body).hexdigest()
        self.nas = "joined/100034_X/September/19-Saturday/100034_X_hour_09_part_45_095236-095336.mp4"
        self.name = "435_Europe_X/September/Saturday/435_X_2026_September_W3_Saturday_hour_02_part_45.mp4"
        (self.clips / self.nas).parent.mkdir(parents=True)
        (self.clips / self.nas).write_bytes(self.body)

    def entry(self, **changes):
        entry = {"path": self.name, "sha256": self.sha, "size_bytes": len(self.body), "nas_paths": ["joined/missing.mp4", self.nas]}
        entry.update(changes)
        return entry

    def map_body(self, *entries):
        return {"generation": "c" * 32, "files": list(entries)}


class SettingsTests(DeliveryServeTestCase):
    def test_off_and_check_carry_no_relay(self):
        self.assertEqual(pull.delivery_serve_settings({"mode": "off"}), (pull.DeliveryServeMode.OFF, None))
        self.assertEqual(pull.delivery_serve_settings({"mode": "check", "relay": {"addr": "x:1", "token": TOKEN}}), (pull.DeliveryServeMode.CHECK, None))

    def test_serve_validates_relay(self):
        mode, relay = pull.delivery_serve_settings({"mode": "serve", "relay": {"addr": "relay.example.org:7000", "token": TOKEN}})
        self.assertIs(mode, pull.DeliveryServeMode.SERVE)
        self.assertEqual(relay, ("relay.example.org:7000", TOKEN))
        for relay in ({"addr": "relay.example.org", "token": TOKEN}, {"addr": "relay.example.org:0", "token": TOKEN},
                      {"addr": "-bad:7000", "token": TOKEN}, {"addr": "relay:7000", "token": "short"},
                      {"addr": "relay:7000", "token": TOKEN + '"'}, {"addr": "relay:7000", "token": TOKEN + "\\"},
                      {"addr": "relay:7000", "token": TOKEN + "{{"}, {"addr": "relay:7000", "token": TOKEN + " x"}):
            with self.assertRaises(ValueError):
                pull.delivery_serve_settings({"mode": "serve", "relay": relay})

    def test_unknown_mode_fails(self):
        with self.assertRaises(ValueError):
            pull.delivery_serve_settings({"mode": "on"})

    def test_frpc_config_forwards_one_loopback_port(self):
        text = pull.frpc_config(("relay.example.org:7000", TOKEN)).decode("ascii")
        self.assertIn('serverAddr = "relay.example.org"\nserverPort = 7000\n', text)
        self.assertIn('auth.token = "%s"' % TOKEN, text)
        self.assertIn('localIP = "127.0.0.1"\nlocalPort = %d\nremotePort = 8080' % pull.DELIVERY_SERVE_PORT, text)
        self.assertEqual(text.count("[[proxies]]"), 1)


class MapTests(DeliveryServeTestCase):
    def test_present_missing_and_unmapped(self):
        generation, files, report = pull.delivery_map(self.clips, self.map_body(
            self.entry(),
            self.entry(path="a/b/c/missing.mp4", nas_paths=["joined/nowhere.mp4"]),
            self.entry(path="a/b/c/unmapped.mp4", nas_paths=[]),
            self.entry(path="a/b/c/resized.mp4", size_bytes=len(self.body) + 1)))
        self.assertEqual(generation, "c" * 32)
        self.assertEqual(files, {self.name: pull.DeliveryFile(self.nas, len(self.body), self.sha)})
        self.assertEqual(report, {"served": 4, "present": 1, "missing": 3, "unmapped": 1,
                                  "present_bytes": len(self.body), "missing_bytes": 3 * len(self.body) + 1})

    def test_exact_check_outcomes_and_candidate_index(self):
        generation, files, report, results = pull.delivery_map_checked(self.clips, self.map_body(
            self.entry(),
            self.entry(path="a/b/c/missing.mp4", nas_paths=["joined/absent.mp4"]),
            self.entry(path="a/b/c/unmapped.mp4", nas_paths=[]),
            self.entry(path="a/b/c/resized.mp4", size_bytes=len(self.body) + 1)))
        self.assertEqual(results, [1, pull.DeliveryCheckOutcome.MISSING.value,
                                  pull.DeliveryCheckOutcome.UNMAPPED.value, pull.DeliveryCheckOutcome.WRONG_SIZE.value])
        self.assertEqual(report["present"], 1)

    def test_symlink_is_not_present(self):
        (self.clips / "joined/link.mp4").symlink_to(self.clips / self.nas)
        _, files, _ = pull.delivery_map(self.clips, self.map_body(self.entry(nas_paths=["joined/link.mp4"])))
        self.assertEqual(files, {})

    def test_linked_directory_candidate_does_not_hide_a_real_one(self):
        (self.clips / "alias").symlink_to(self.clips / "joined", target_is_directory=True)
        linked = "alias/" + self.nas.split("/", 1)[1]
        _, files, _ = pull.delivery_map(self.clips, self.map_body(self.entry(nas_paths=[linked, self.nas])))
        self.assertEqual(files[self.name].nas_path, self.nas)

    def test_unsafe_or_duplicate_entries_fail(self):
        for bad in (["../etc/passwd"], ["/etc/passwd"], ["joined/../x.mp4"], ["joined//x.mp4"], ["a\\b"], ["a\0b"], [""], "joined/x.mp4"):
            with self.assertRaises(ValueError):
                pull.delivery_map(self.clips, self.map_body(self.entry(nas_paths=bad)))
        for bad in ({"sha256": "X" * 64}, {"size_bytes": True}, {"size_bytes": 0}, {"path": ""}):
            with self.assertRaises(ValueError):
                pull.delivery_map(self.clips, self.map_body(self.entry(**bad)))
        with self.assertRaises(ValueError):
            pull.delivery_map(self.clips, self.map_body(self.entry(), self.entry()))
        with self.assertRaises(ValueError):
            pull.delivery_map(self.clips, {"generation": "nope", "files": []})


class RangeTests(unittest.TestCase):
    def test_ranges(self):
        cases = {None: (200, 0, 99), "bytes=0-9": (206, 0, 9), "bytes=90-": (206, 90, 99), "bytes=90-500": (206, 90, 99),
                 "bytes=-10": (206, 90, 99), "bytes=-500": (206, 0, 99), "bytes=-0": (416, 0, 0), "bytes=100-": (416, 0, 0),
                 "bytes=9-1": (200, 0, 99), "bytes=0-1,5-6": (200, 0, 99), "items=0-1": (200, 0, 99), "bytes=-": (200, 0, 99)}
        for header, expected in cases.items():
            self.assertEqual(pull.delivery_range(header, 100), expected, header)


class ServerTests(DeliveryServeTestCase):
    def setUp(self):
        super().setUp()
        self.delivery = pull.DeliveryState(self.clips)
        _, self.delivery.files, _ = pull.delivery_map(self.clips, self.map_body(self.entry()))
        self.delivery.serve_until = pull.time.monotonic() + 600
        self.server = pull.DeliveryServer(self.delivery, port=0)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.port = self.server.server_address[1]
        self.url = "/v1/%s/%s" % (self.sha, urllib.parse.quote(self.name))
        self.before = snapshot(self.clips)

    def tearDown(self):
        self.assertEqual(snapshot(self.clips), self.before, "the server changed the clips tree")

    def request(self, method, path, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        connection.request(method, path, headers=headers or {})
        response = connection.getresponse()
        data = response.read()
        connection.close()
        return response, data

    def test_switching_off_cuts_a_transfer_in_flight(self):
        big = os.urandom(32 * 1024 * 1024)
        (self.clips / "joined/big.mp4").write_bytes(big)
        sha = hashlib.sha256(big).hexdigest()
        self.delivery.files = dict(self.delivery.files, **{"big.mp4": pull.DeliveryFile("joined/big.mp4", len(big), sha)})
        self.before = snapshot(self.clips)
        with mock.patch.object(pull, "DELIVERY_SEND_CHUNK", 64 * 1024):
            connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
            connection.request("GET", "/v1/%s/big.mp4" % sha)
            response = connection.getresponse()
            received = len(response.read(1024 * 1024))
            self.delivery.refuse()  # the switch loop's off ...
            self.delivery.serve_until = pull.time.monotonic() + 600  # ... and serving resumed before the chunk returned
            try:
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    received += len(chunk)
            except http.client.IncompleteRead as short:
                received += len(short.partial)
            connection.close()
        self.assertEqual(response.status, 200)
        self.assertLess(received, len(big) // 2)

    def test_off_closes_open_connections_mid_chunk(self):
        big = os.urandom(32 * 1024 * 1024)
        (self.clips / "joined/big.mp4").write_bytes(big)
        sha = hashlib.sha256(big).hexdigest()
        self.delivery.files = dict(self.delivery.files, **{"big.mp4": pull.DeliveryFile("joined/big.mp4", len(big), sha)})
        self.before = snapshot(self.clips)
        with mock.patch.object(pull, "DELIVERY_SEND_CHUNK", len(big)):  # one chunk: only closing the socket can cut it
            connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
            connection.request("GET", "/v1/%s/big.mp4" % sha)
            response = connection.getresponse()
            received = len(response.read(1024 * 1024))
            self.delivery.refuse()
            self.delivery.serve_until = pull.time.monotonic() + 600
            started = pull.time.monotonic()
            try:
                while True:
                    chunk = response.read(256 * 1024)
                    if not chunk:
                        break
                    received += len(chunk)
                    pull.time.sleep(0.01)  # a slow reader
            except (http.client.IncompleteRead, ConnectionError) as short:
                received += len(getattr(short, "partial", b""))
            connection.close()
        self.assertLess(received, len(big) // 2)
        self.assertLess(pull.time.monotonic() - started, 5)

    def test_a_stalled_receiver_times_out(self):
        self.assertEqual(pull.DeliveryRequestHandler.timeout, pull.DELIVERY_SOCKET_TIMEOUT_SEC)
        big = os.urandom(32 * 1024 * 1024)
        (self.clips / "joined/big.mp4").write_bytes(big)
        sha = hashlib.sha256(big).hexdigest()
        self.delivery.files = dict(self.delivery.files, **{"big.mp4": pull.DeliveryFile("joined/big.mp4", len(big), sha)})
        self.before = snapshot(self.clips)
        with mock.patch.object(pull.DeliveryRequestHandler, "timeout", 0.5):
            connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
            connection.request("GET", "/v1/%s/big.mp4" % sha)
            response = connection.getresponse()
            pull.time.sleep(2)  # never read: the server's send stalls, then times out
            try:
                received = len(response.read())
            except http.client.IncompleteRead as short:
                received = len(short.partial)
            connection.close()
        self.assertLess(received, len(big))

    def test_binds_loopback_only(self):
        self.assertEqual(self.server.server_address[0], "127.0.0.1")

    def test_get_head_and_ranges(self):
        response, data = self.request("GET", self.url)
        self.assertEqual((response.status, data), (200, self.body))
        self.assertEqual(response.getheader("ETag"), '"%s"' % self.sha)
        self.assertEqual(response.getheader("Content-Type"), "video/mp4")
        self.assertIn("immutable", response.getheader("Cache-Control"))
        response, data = self.request("HEAD", self.url)
        self.assertEqual((response.status, data, response.getheader("Content-Length")), (200, b"", str(len(self.body))))
        response, data = self.request("GET", self.url, {"Range": "bytes=5-14"})
        self.assertEqual((response.status, data, response.getheader("Content-Range")), (206, self.body[5:15], "bytes 5-14/%d" % len(self.body)))
        response, data = self.request("GET", self.url, {"Range": "bytes=%d-" % len(self.body)})
        self.assertEqual((response.status, response.getheader("Content-Range")), (416, "bytes */%d" % len(self.body)))
        response, data = self.request("GET", self.url + "?cache=1")
        self.assertEqual((response.status, data), (200, self.body))

    def test_only_mapped_names_with_their_sha(self):
        for path in ("/v1/%s/%s" % ("0" * 64, urllib.parse.quote(self.name)),
                     "/v1/%s/%s" % (self.sha, urllib.parse.quote(self.nas)),
                     "/v1/%s/../../../etc/passwd" % self.sha,
                     "/v1/%s/%%2e%%2e/%%2e%%2e/etc/passwd" % self.sha,
                     "/v1/%s/%%ff" % self.sha,
                     "/" + self.nas, "/", "/v1/", "//etc/passwd"):
            response, data = self.request("GET", path)
            self.assertEqual((response.status, data), (404, b""), path)

    def test_unconfirmed_switch_serves_nothing(self):
        self.delivery.serve_until = pull.time.monotonic()
        self.assertEqual(self.request("GET", self.url)[0].status, 503)

    def test_fifo_is_refused_without_blocking(self):
        fifo = self.clips / "joined/pipe.mp4"
        pull.os.mkfifo(fifo)
        self.before = snapshot(self.clips)
        self.delivery.files = dict(self.delivery.files, **{"a/b/c/pipe.mp4": pull.DeliveryFile("joined/pipe.mp4", 0, self.sha)})
        self.assertEqual(self.request("GET", "/v1/%s/a/b/c/pipe.mp4" % self.sha)[0].status, 404)

    def test_every_other_method_is_refused(self):
        for method in ("PUT", "POST", "DELETE", "PATCH", "OPTIONS", "MKCOL", "MOVE", "COPY", "PROPFIND", "TRACE"):
            response, data = self.request(method, self.url)
            self.assertEqual((response.status, response.getheader("Allow")), (405, "GET, HEAD"), method)
        self.assertTrue((self.clips / self.nas).exists())

    def test_refuses_a_changed_or_linked_file(self):
        target = self.clips / self.nas
        target.rename(self.root / "moved.mp4")
        target.symlink_to(self.root / "moved.mp4")
        self.before = snapshot(self.clips)
        self.assertEqual(self.request("GET", self.url)[0].status, 404)
        target.unlink()
        (self.root / "moved.mp4").rename(target)
        directory = self.clips / "joined/100034_X"
        directory.rename(self.root / "outside")
        directory.symlink_to(self.root / "outside")
        self.before = snapshot(self.clips)
        self.assertEqual(self.request("GET", self.url)[0].status, 404)
        directory.unlink()
        (self.root / "outside").rename(directory)
        with open(target, "ab") as grow:
            grow.write(b"x")
        self.before = snapshot(self.clips)
        self.assertEqual(self.request("GET", self.url)[0].status, 404)


class StaleTunnelTests(DeliveryServeTestCase):
    def scan(self, parents, exes):
        def parent(pid):
            if isinstance(parents[pid], Exception):
                raise parents[pid]
            return parents[pid]

        def readlink(path):
            pid = int(path.split("/")[2])
            if isinstance(exes[pid], Exception):
                raise exes[pid]
            return exes[pid]

        names = [str(pid) for pid in parents] + ["self", "net"]
        with mock.patch.object(pull.os, "listdir", return_value=names), \
                mock.patch.object(pull, "proc_parent", side_effect=parent), \
                mock.patch.object(pull.os, "readlink", side_effect=readlink), \
                mock.patch.object(pull, "stop_child") as stopped:
            pull.stop_stale_frpc()
        return [c.args[0] for c in stopped.call_args_list]

    def test_stops_only_our_own_memory_run_frpc(self):
        me = os.getpid()
        parents = {7: me, 8: 1234, 9: me, 10: FileNotFoundError(10), 11: me, 12: ProcessLookupError(12), 13: me}
        exes = {7: pull.FRPC_EXE, 8: pull.FRPC_EXE, 9: "/usr/bin/python3", 11: FileNotFoundError(11),
                13: "/memfd:stoarama-frpc-config (deleted)"}
        self.assertEqual(self.scan(parents, exes), [7])

    def test_unexpected_errors_are_raised_not_hidden(self):
        with self.assertRaises(PermissionError):
            self.scan({7: os.getpid()}, {7: PermissionError(7)})


@unittest.skipUnless(sys.platform.startswith("linux"), "memfd and /proc are Linux")
class MemoryTunnelLinuxTests(unittest.TestCase):
    """The real launch path, run on Linux CI: a program and its config run from memory files."""

    def run_from_memory(self, script):
        binary = pull.memory_file(pull.FRPC_MEMORY_NAME, Path("/bin/sh").read_bytes())
        config = pull.memory_file("stoarama-frpc-config", script)
        try:
            return pull.frpc_process(binary, config)
        finally:
            os.close(binary)
            os.close(config)

    def test_program_and_config_run_from_memory(self):
        process = self.run_from_memory(b"#!/bin/sh\necho from-memory\n")
        with process.stdout:
            self.assertEqual(process.stdout.read(), b"from-memory\n")
        self.assertEqual(process.wait(10), 0)

    def test_stale_tunnel_without_an_owner_is_stopped_and_reaped_and_nothing_else(self):
        # As after a self-update: our child, but no Popen object owns it. Two commands keep the
        # memory-run shell itself alive as the parent of sleep.
        binary = pull.memory_file(pull.FRPC_MEMORY_NAME, Path("/bin/sh").read_bytes())
        try:
            os.set_inheritable(binary, True)
            path = pull.PROC_FD % binary
            pid = os.posix_spawn(path, [path, "-c", "sleep 20; :"], dict(os.environ))
        finally:
            os.close(binary)
        tunnel = SimpleNamespace(pid=pid)
        bystander = subprocess.Popen(["sleep", "30"])
        self.addCleanup(bystander.wait)
        self.addCleanup(bystander.kill)
        for _ in range(100):  # the exec is asynchronous
            if os.readlink("/proc/%d/exe" % tunnel.pid) == pull.FRPC_EXE:
                break
            pull.time.sleep(0.05)
        self.assertEqual(os.readlink("/proc/%d/exe" % tunnel.pid), pull.FRPC_EXE)
        pull.stop_stale_frpc()
        with self.assertRaises(ProcessLookupError):
            os.kill(tunnel.pid, 0)  # stopped and reaped, not left a zombie
        self.assertIsNone(bystander.poll())

    @unittest.skipUnless(os.environ.get("STOARAMA_FRPC_LIVE_TEST") == "1", "downloads the pinned frpc")
    def test_pinned_frpc_accepts_its_memory_config(self):
        binary = pull.memory_file(pull.FRPC_MEMORY_NAME, pull.frpc_binary())
        config = pull.memory_file("stoarama-frpc-config", pull.frpc_config(("relay.example.org:7000", TOKEN)))
        try:
            run = subprocess.run([pull.PROC_FD % binary, "verify", "-c", pull.PROC_FD % config], pass_fds=(binary, config),
                                 capture_output=True, text=True, timeout=60)
        finally:
            os.close(binary)
            os.close(config)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn("syntax is ok", run.stdout + run.stderr)


class LoopTests(DeliveryServeTestCase):
    def run_loop(self, settings, mapped=None, frpc=None, polls=1, on_wait=None):
        stop = threading.Event()
        logs = []
        waits = []

        def wait(_seconds):
            waits.append(1)
            if on_wait is not None:
                on_wait(len(waits))
            if len(waits) >= polls:
                stop.set()
            return stop.is_set()

        stop.wait = wait
        patches = [mock.patch.object(pull, "request_json", side_effect=[settings] if isinstance(settings, dict) else settings),
                   mock.patch.object(pull, "fetch_delivery_map", **({"side_effect": mapped} if isinstance(mapped, list) else {"return_value": mapped or self.map_body(self.entry())})),
                   mock.patch.object(pull, "log", side_effect=lambda level, message: logs.append((level, message))),
                   mock.patch.object(pull, "DELIVERY_SERVE_PORT", 0)]
        if frpc is not None:
            patches.append(mock.patch.object(pull, "frpc_binary", return_value=b"frpc"))
            patches.append(mock.patch.object(pull, "memory_file", side_effect=frpc))
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        pull.delivery_serve_loop(self.cfg, stop)
        return logs

    def test_off_fetches_no_map(self):
        with mock.patch.object(pull, "delivery_map", side_effect=AssertionError("mapped while off")):
            logs = self.run_loop({"mode": "off"})
        self.assertEqual(logs, [])

    def test_the_loop_runs_the_deadline_watchdog_for_its_lifetime(self):
        calls, started = [], threading.Event()

        def watch(state, stop):
            calls.append(stop)
            started.set()

        with mock.patch.object(pull.DeliveryState, "watch", autospec=True, side_effect=watch):
            self.run_loop({"mode": "off"})
        self.assertTrue(started.wait(5))
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0].is_set())  # stopped when the loop ends

    def test_missing_switch_endpoint_is_off(self):
        error = urllib.error.HTTPError("u", 404, "not found", {}, None)
        with mock.patch.object(pull, "delivery_map", side_effect=AssertionError("mapped while off")):
            self.assertEqual(self.run_loop(error), [])

    def test_check_reports_without_serving(self):
        with mock.patch.object(pull, "DeliveryServer", side_effect=AssertionError("served in check mode")):
            logs = self.run_loop({"mode": "check"})
        self.assertEqual(logs, [("INFO", "delivery-serve mode=check generation=%s served=1 present=1 missing=0 unmapped=0 present_bytes=%d missing_bytes=0" % ("c" * 32, len(self.body)))])

    def test_dns_streak_is_logged_and_ends_on_confirmation(self):
        failures = [urllib.error.URLError(socket.gaierror(-2, "DNS")) for _ in range(2)]
        logs = self.run_loop(failures + [{"mode": "off"}], polls=3)
        self.assertEqual(len(logs), 3)
        self.assertIn("dns_streak=1", logs[0][1])
        self.assertIn("dns_streak=2", logs[1][1])
        self.assertIn("dns_streak_ended=2", logs[2][1])
        self.assertIn("next=confirmed", logs[2][1])

    def test_check_posts_exact_map_report_and_retries_without_rescan(self):
        body = self.map_body(self.entry())
        body.update(map_sha256="a" * 64, observed_at="2026-12-04T08:00:00Z")
        calls = []
        def request(cfg, method, path, **kwargs):
            if method == "GET":
                return {"mode": "check"}
            calls.append(kwargs["body"])
            if len(calls) == 1:
                raise OSError("offline")
            return {"ok": True}
        with mock.patch.object(pull, "CLIENT_VERSION", pull.SERVE_CHECK_CLIENT_VERSION), \
             mock.patch.object(pull, "request_json", side_effect=request), \
             mock.patch.object(pull, "fetch_delivery_map", return_value=body) as fetch:
            # Run loop with the helper's patches bypassing its request_json mock.
            stop = threading.Event()
            polls = []
            def wait(_):
                polls.append(1)
                if len(polls) == 2:
                    stop.set()
                return stop.is_set()
            stop.wait = wait
            pull.delivery_serve_loop(self.cfg, stop)
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(calls[0]["results"], [1])
        self.assertEqual(calls[0]["map_sha256"], "a" * 64)

    def test_serve_runs_and_stops_the_tunnel_writing_nothing(self):
        memory, started = {}, []
        real_popen = pull.subprocess.Popen

        def memory_file(name, data):
            memory[name] = data
            return os.open(os.devnull, os.O_RDONLY)

        def frpc_process(binary, config):
            started.append(real_popen(["sleep", "30"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT))
            return started[-1]

        before = snapshot(self.root)
        with mock.patch.object(pull, "frpc_process", side_effect=frpc_process):
            logs = self.run_loop({"mode": "serve", "relay": {"addr": "relay.example.org:7000", "token": TOKEN}}, frpc=memory_file)
        self.assertEqual(len(started), 1)
        self.assertIsNotNone(started[0].poll(), "frpc kept running after the loop stopped")
        self.assertEqual(memory[pull.FRPC_MEMORY_NAME], b"frpc")
        self.assertIn(TOKEN, memory["stoarama-frpc-config"].decode())
        self.assertEqual(snapshot(self.root), before)  # no file in clips or state was added, removed or changed
        self.assertFalse(any(TOKEN in message for _, message in logs))

    def test_a_map_that_cannot_refresh_expires(self):
        states, seen = [], []
        real_state = pull.DeliveryState

        def state(output_dir):
            states.append(real_state(output_dir))
            return states[-1]

        with mock.patch.object(pull, "DeliveryState", side_effect=state), mock.patch.object(pull, "DELIVERY_MAP_REFRESH_SEC", 0), \
                mock.patch.object(pull, "DELIVERY_MAP_MAX_AGE_SEC", -1):
            logs = self.run_loop([{"mode": "check"}] * 2, mapped=[self.map_body(self.entry()), RuntimeError("map down")], polls=2,
                                 on_wait=lambda poll: seen.append(len(states[0].files)))
        self.assertEqual(seen, [1, 0])
        self.assertIn(("ERROR", "delivery-serve map older than -1 s: serving nothing until a refresh succeeds"), logs)

    def test_a_failed_refresh_within_the_max_age_keeps_the_map(self):
        states, seen = [], []
        real_state = pull.DeliveryState

        def state(output_dir):
            states.append(real_state(output_dir))
            return states[-1]

        with mock.patch.object(pull, "DeliveryState", side_effect=state), mock.patch.object(pull, "DELIVERY_MAP_REFRESH_SEC", 0):
            logs = self.run_loop([{"mode": "check"}] * 2, mapped=[self.map_body(self.entry()), RuntimeError("map down")], polls=2,
                                 on_wait=lambda poll: seen.append(len(states[0].files)))
        self.assertEqual(seen, [1, 1])
        self.assertFalse([message for level, message in logs if level == "ERROR"])

    def test_switching_off_closes_the_server_even_when_the_stale_scan_fails(self):
        events, servers, started = [], [], []
        real_server, real_popen = pull.DeliveryServer, pull.subprocess.Popen
        scans = iter([None, PermissionError("scan refused"), None])

        def scan():
            events.append("scan")
            failure = next(scans)
            if failure:
                raise failure

        def server(*args):
            events.append("server")
            servers.append(real_server(*args))
            return servers[-1]

        def frpc_process(binary, config):
            started.append(real_popen(["sleep", "30"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT))
            return started[-1]

        closed_after_off = []

        def on_wait(poll):
            if poll == 2:  # right after the off poll, before the loop's final cleanup
                closed_after_off.append(servers[0].socket.fileno() == -1)
                closed_after_off.append(started[0].poll() is not None)

        relay = {"mode": "serve", "relay": {"addr": "relay.example.org:7000", "token": TOKEN}}
        with mock.patch.object(pull, "stop_stale_frpc", side_effect=scan), mock.patch.object(pull, "DeliveryServer", side_effect=server), \
                mock.patch.object(pull, "frpc_process", side_effect=frpc_process):
            logs = self.run_loop([relay, {"mode": "off"}], frpc=lambda name, data: os.open(os.devnull, os.O_RDONLY), polls=2, on_wait=on_wait)
        self.assertEqual(events[:2], ["scan", "server"])  # stale tunnels go before the server opens
        self.assertIn(("ERROR", "delivery-serve off failed: scan refused"), logs)
        self.assertEqual(closed_after_off, [True, True])  # server closed and tunnel stopped despite the failed scan


class SendRangeTests(unittest.TestCase):
    class Connection:
        def __init__(self, data, per_call):
            self.data, self.per_call, self.calls, self.out = data, per_call, [], b""

        def sendfile(self, source, offset, count):
            self.calls.append((offset, count))
            chunk = self.data[offset:offset + min(count, self.per_call)]
            self.out += chunk
            return len(chunk)

    def test_ranges_partial_sends_and_chunks_cover_exactly_the_range(self):
        data = bytes(range(256)) * 40
        with mock.patch.object(pull, "DELIVERY_SEND_CHUNK", 1000):
            for start, end, per_call in ((0, len(data) - 1, 10 ** 9), (1500, 7499, 700), (9, 9, 1)):
                connection = self.Connection(data, per_call)
                self.assertTrue(pull.send_range(connection, None, start, end - start + 1, lambda: True))
                self.assertEqual(connection.out, data[start:end + 1])
                self.assertTrue(all(count <= 1000 for _, count in connection.calls))

    def test_early_end_of_file_raises(self):
        with self.assertRaises(ConnectionError):
            pull.send_range(self.Connection(b"x" * 100, 10 ** 9), None, 0, 200, lambda: True)

    def test_cut_when_serving_stops(self):
        answers = iter([True, True, False])
        connection = self.Connection(b"x" * 5000, 10 ** 9)
        with mock.patch.object(pull, "DELIVERY_SEND_CHUNK", 1000):
            self.assertFalse(pull.send_range(connection, None, 0, 5000, lambda: next(answers)))
        self.assertEqual(connection.calls, [(0, 1000), (1000, 1000)])

    def test_the_watchdog_cuts_connections_when_the_deadline_passes(self):
        state = pull.DeliveryState(Path("."))
        connection = mock.Mock()
        state.track(connection)
        state.serve_until = pull.time.monotonic() + 0.2
        stop = threading.Event()
        with mock.patch.object(pull, "DELIVERY_WATCH_SEC", 0.05):
            watcher = threading.Thread(target=state.watch, args=(stop,))
            watcher.start()
            pull.time.sleep(0.6)
            stop.set()
            watcher.join(5)
        connection.shutdown.assert_called_once_with(pull.socket.SHUT_RDWR)
        self.assertEqual(state.serve_until, 0.0)

    def test_the_watchdog_never_refuses_a_fresh_confirmation(self):
        state = pull.DeliveryState(Path("."))
        state.confirm(pull.time.monotonic() + 600)
        epoch, stop = state.epoch, threading.Event()
        with mock.patch.object(pull, "DELIVERY_WATCH_SEC", 0.02):
            watcher = threading.Thread(target=state.watch, args=(stop,))
            watcher.start()
            pull.time.sleep(0.2)
            stop.set()
            watcher.join(5)
        self.assertTrue(state.serving(epoch))

    def test_off_changes_the_epoch(self):
        state = pull.DeliveryState(Path("."))
        state.serve_until = pull.time.monotonic() + 600
        epoch = state.epoch
        self.assertTrue(state.serving(epoch))
        state.refuse()
        state.serve_until = pull.time.monotonic() + 600
        self.assertFalse(state.serving(epoch))
        self.assertTrue(state.serving(state.epoch))


class DeliveryServeStopTests(DeliveryServeTestCase):
    def test_a_tunnel_that_fails_to_stop_stays_owned_and_blocks_serving(self):
        serve = pull.DeliveryServe(self.cfg)
        tunnel = mock.Mock(**{"terminate.side_effect": OSError("refused"), "poll.return_value": None})
        relay = ("relay:7000", TOKEN)
        serve.tunnel, serve.relay, serve.server = tunnel, relay, mock.Mock()
        with mock.patch.object(pull, "stop_stale_frpc") as scan, mock.patch.object(pull, "DeliveryServer") as server:
            with self.assertRaises(OSError):
                serve.stop()
            self.assertIs(serve.tunnel, tunnel)  # still owned: nothing else may reap it
            self.assertIsNone(serve.server)  # but the server closed
            with self.assertRaises(OSError):  # the same relay retries the stop instead of returning early
                serve.start(relay)
            scan.assert_not_called()  # never scans while an owned tunnel is unstopped
            server.assert_not_called()  # and never reopens the server

    def test_a_failed_shutdown_still_closes_the_socket(self):
        serve = pull.DeliveryServe(self.cfg)
        server = serve.server = mock.Mock(**{"shutdown.side_effect": RuntimeError("stuck")})
        with mock.patch.object(pull, "stop_stale_frpc"), self.assertRaises(RuntimeError):
            serve.stop()
        server.server_close.assert_called_once_with()
        self.assertIsNone(serve.server)


if __name__ == "__main__":
    unittest.main()
