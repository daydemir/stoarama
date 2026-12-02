import hashlib
import http.client
import os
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
    return sorted((str(p.relative_to(root)), p.lstat().st_size, p.lstat().st_ino) for p in Path(root).rglob("*"))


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
                      {"addr": "relay:7000", "token": TOKEN + '"'}, {"addr": "relay:7000", "token": TOKEN + "\\"}):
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
    def test_stops_only_processes_run_from_the_state_frp_dir(self):
        links = {"/proc/7/exe": str(self.state / "frp/frpc-0.70.0"), "/proc/8/exe": "/usr/bin/python3",
                 "/proc/9/exe": str(self.state / "frpx/frpc-0.71.1"), "/proc/10/exe": str(self.state / "frp/other"),
                 "/proc/11/exe": str(self.state / "frp/frpc-0.71.1")}

        def readlink(path):
            if path == "/proc/12/exe":
                raise FileNotFoundError(path)
            return links[path]

        def kill(pid, _signal):
            if pid == 11:
                raise ProcessLookupError(pid)

        with mock.patch.object(pull.os, "listdir", return_value=["7", "8", "9", "10", "11", "12", "self"]), \
                mock.patch.object(pull.os, "readlink", side_effect=readlink), \
                mock.patch.object(pull.os, "kill", side_effect=kill) as killed:
            pull.stop_stale_frpc(self.cfg)
        self.assertEqual(killed.call_args_list, [mock.call(7, pull.signal.SIGTERM), mock.call(11, pull.signal.SIGTERM)])

    def test_state_dir_inside_clips_is_refused(self):
        cfg = SimpleNamespace(output_dir=self.clips, state_dir=self.clips / "state")
        with self.assertRaises(RuntimeError):
            pull.delivery_state_dir(cfg)
        (self.root / "alias").symlink_to(self.clips, target_is_directory=True)
        with self.assertRaises(RuntimeError):
            pull.delivery_state_dir(SimpleNamespace(output_dir=self.clips, state_dir=self.root / "alias"))
        self.assertFalse((self.clips / "state").exists())
        self.assertFalse((self.clips / "frp").exists())  # refused before creating anything
        self.assertEqual(pull.delivery_state_dir(self.cfg), self.state / "frp")

    def test_state_files_replace_links_instead_of_writing_through_them(self):
        (self.state / "frp").mkdir()
        outside = self.root / "outside.txt"
        outside.write_text("keep")
        (self.state / "frp/frpc.toml").symlink_to(outside)
        pull.write_delivery_state_file(self.state / "frp/frpc.toml", b"new", 0o600)
        self.assertEqual(outside.read_text(), "keep")
        self.assertEqual((self.state / "frp/frpc.toml").read_bytes(), b"new")
        self.assertFalse((self.state / "frp/frpc.toml").is_symlink())


class LoopTests(DeliveryServeTestCase):
    def run_loop(self, settings, mapped=None, frpc=None):
        stop = threading.Event()
        logs = []
        waits = []

        def wait(_seconds):
            waits.append(1)
            stop.set()
            return True

        stop.wait = wait
        patches = [mock.patch.object(pull, "request_json", side_effect=[settings] if isinstance(settings, dict) else settings),
                   mock.patch.object(pull, "fetch_delivery_map", return_value=mapped or self.map_body(self.entry())),
                   mock.patch.object(pull, "log", side_effect=lambda level, message: logs.append((level, message))),
                   mock.patch.object(pull, "DELIVERY_SERVE_PORT", 0)]
        if frpc is not None:
            patches.append(mock.patch.object(pull, "frpc_binary", return_value=frpc))
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        pull.delivery_serve_loop(self.cfg, stop)
        return logs

    def test_off_fetches_no_map(self):
        with mock.patch.object(pull, "delivery_map", side_effect=AssertionError("mapped while off")):
            logs = self.run_loop({"mode": "off"})
        self.assertEqual(logs, [])

    def test_missing_switch_endpoint_is_off(self):
        error = urllib.error.HTTPError("u", 404, "not found", {}, None)
        with mock.patch.object(pull, "delivery_map", side_effect=AssertionError("mapped while off")):
            self.assertEqual(self.run_loop(error), [])

    def test_check_reports_without_serving(self):
        with mock.patch.object(pull, "DeliveryServer", side_effect=AssertionError("served in check mode")):
            logs = self.run_loop({"mode": "check"})
        self.assertEqual(logs, [("INFO", "delivery-serve mode=check generation=%s served=1 present=1 missing=0 unmapped=0 present_bytes=%d missing_bytes=0" % ("c" * 32, len(self.body)))])

    def test_serve_runs_and_stops_the_tunnel(self):
        frpc = self.root / ("frpc-%s" % pull.FRPC_VERSION)
        frpc.write_text("#!/bin/sh\nexec sleep 30\n")
        frpc.chmod(0o700)
        started = []
        real_popen = pull.subprocess.Popen

        def popen(*args, **kwargs):
            started.append(real_popen(*args, **kwargs))
            return started[-1]

        with mock.patch.object(pull.subprocess, "Popen", side_effect=popen):
            logs = self.run_loop({"mode": "serve", "relay": {"addr": "relay.example.org:7000", "token": TOKEN}}, frpc=frpc)
        self.assertEqual(len(started), 1)
        self.assertIsNotNone(started[0].poll(), "frpc kept running after the loop stopped")
        config = (self.state / "frp/frpc.toml")
        self.assertEqual(config.stat().st_mode & 0o777, 0o600)
        self.assertIn(TOKEN, config.read_text())
        self.assertEqual(sorted(p.name for p in (self.state / "frp").iterdir()), ["frpc.toml"])
        self.assertFalse(any(TOKEN in message for _, message in logs))


if __name__ == "__main__":
    unittest.main()
