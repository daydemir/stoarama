import concurrent.futures
from contextlib import ExitStack
import datetime
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock
import urllib.error

import test_stoarama_pull as support

pull = support.pull


class FastCopyTests(unittest.TestCase):
    def setUp(self):
        self.resources = ExitStack()
        self.addCleanup(self.resources.close)
        tmp = self.resources.enter_context(tempfile.TemporaryDirectory())
        self.cfg = support.NASPullTests().config(Path(tmp))
        self.runtime = pull.Runtime(self.cfg)
        self.inventory = pull.Inventory(self.cfg)
        self.addCleanup(self.inventory.close)
        self.stop = threading.Event()
        self.body = b"whole-object footage"
        self.etag = '"etag-123"'
        self.calls = []
        self.patch("r2_copy_resources", return_value=pull.R2_COPY_FLOOR + 2_000_000_000)
        self.patch("storage_status", return_value={"available": True, "free_bytes": pull.R2_COPY_FLOOR + 2_000_000_000})
        self.patch("CLIENT_VERSION", pull.FAST_COPY_CLIENT_VERSION)
        self.patch("R2_COPY_TELEMETRY", pull.R2CopyTelemetry())

    def patch(self, name, *args, **kwargs):
        return self.resources.enter_context(mock.patch.object(pull, name, *args, **kwargs))

    def task(self, n=1):
        item = dict(kind="raw", source_id=n, stream_id=3, recording_id=2,
                    relative_path="p/clip-%d.mp4" % n, size_bytes=len(self.body),
                    sha256=hashlib.sha256(self.body).hexdigest())
        task = dict(id=n, token="%048x" % n, etag=self.etag[1:-1], item=item,
                    policy_sha256=pull.R2_RETIRE_COPY_POLICY,
                    clip=dict(item, clip_id=n, clip_start_at="2026-09-20T00:00:00Z",
                              clip_end_at="2026-09-20T00:01:00Z"),
                    url="https://r2.example/copy/%d?signature=test" % n,
                    headers={"If-Match": [self.etag]})
        item["object_key"] = "raw/%d.mp4" % n
        return task

    def open(self, request, timeout):
        self.assertEqual(request.get_header("If-match"), self.etag)
        response = io.BytesIO(self.body)
        response.status = 200
        response.headers = {"ETag": self.etag, "Content-Length": str(len(self.body))}
        return response

    def path(self, task):
        return self.cfg.output_dir / task["item"]["relative_path"]

    def local(self, task):
        return pull.r2_fast_copy_local(self.cfg, self.runtime, self.inventory, self.stop, threading.Event(),
                                       time.monotonic() + 60, task, False)

    def response(self, status, body, headers):
        response = io.BytesIO(body)
        response.status = status
        response.headers = {key: value for key, value in {"ETag": self.etag, **headers}.items() if value is not None}
        return response

    def truncated(self, received):
        # The object's full headers, then the connection ends after `received` bytes.
        def open_(request, timeout):
            self.assertIsNone(request.get_header("Range"))
            return self.response(200, self.body[:received], {"Content-Length": str(len(self.body))})
        return open_

    def ranged(self, start, *, status=206, body=None, content_range=None, etag=""):
        def open_(request, timeout):
            self.assertEqual(request.get_header("Range"), "bytes=%d-" % start)
            self.assertEqual(request.get_header("If-match"), self.etag)
            tail = self.body[start:] if body is None else body
            return self.response(status, tail, {
                "ETag": self.etag if etag == "" else etag, "Content-Length": str(len(tail)),
                "Content-Range": content_range or "bytes %d-%d/%d" % (start, len(self.body) - 1, len(self.body))})
        return open_

    def opener(self, open_):
        return mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=open_))

    def partial(self, task):
        return self.path(task).parent / (".%s.r2-copy-%d.part" % (self.path(task).name, task["item"]["source_id"]))

    def resume_row(self, task):
        with self.inventory.lock:
            return self.inventory.db.execute("SELECT partial_bytes, partial_sha256 FROM r2_fast_copy_resume WHERE item_id=?",
                                             (task["id"],)).fetchone()

    def interrupt(self, task, received):
        with self.opener(self.truncated(received)), self.assertRaisesRegex(pull.R2CopyHold, "copy GET truncated"):
            self.local(task)
        self.assertEqual(self.partial(task).read_bytes(), self.body[:received])
        self.assertEqual(self.resume_row(task), (received, hashlib.sha256(self.body[:received]).hexdigest()))
        self.assertFalse(self.path(task).exists())

    def assert_published(self, task):
        self.assertEqual(self.path(task).read_bytes(), self.body)
        self.assertFalse(self.partial(task).exists())
        self.assertIsNone(self.resume_row(task))
        self.assertEqual(self.runtime.capacity_reserved_bytes, 0)

    def test_truncated_or_timed_out_get_resumes_by_range_to_exact_bytes(self):
        self.interrupt(self.task(1), 8)
        task = self.task(2)
        def times_out(request, timeout):
            response = self.response(200, b"", {"Content-Length": str(len(self.body))})
            reads = iter([self.body[:5], TimeoutError("read timed out")])
            def read1(n):
                value = next(reads)
                if isinstance(value, Exception):
                    raise value
                return value
            response.read1 = read1
            return response
        with self.opener(times_out), self.assertRaises(TimeoutError):
            self.local(task)
        self.assertEqual(self.resume_row(task), (5, hashlib.sha256(self.body[:5]).hexdigest()))
        for task, start in ((self.task(1), 8), (task, 5)):
            with self.opener(self.ranged(start)):
                info, _, committed = self.local(task)
            self.assertEqual(committed, len(self.body))
            self.assertEqual(info.st_size, len(self.body))
            self.assert_published(task)

    def test_changed_etag_discards_partial_and_restarts(self):
        task = self.task()
        self.interrupt(task, 8)
        self.etag = '"etag-456"'
        task.update(etag="etag-456", headers={"If-Match": [self.etag]})
        def fresh(request, timeout):
            self.assertIsNone(request.get_header("Range"))
            return self.open(request, timeout)
        with self.opener(fresh):
            self.local(task)
        self.assert_published(task)

    def test_refused_resume_restarts_from_zero(self):
        cases = [dict(status=200, body=None), dict(content_range="bytes 8-18/20"),
                 dict(content_range="bytes 0-19/20"), dict(body=b"x" * 12),
                 dict(etag=None), dict(etag='W/"etag-123"'), dict(etag='"bad etag"')]
        for n, case in enumerate(cases, 1):
            with self.subTest(case=case):
                task = self.task(n)
                self.interrupt(task, 8)
                if case.get("status") == 200:
                    case["body"] = self.body
                with self.opener(self.ranged(8, **case)), self.assertRaises(pull.R2FastCopyRestart):
                    self.local(task)
                self.assertIsNone(self.resume_row(task))
                self.assertFalse(self.path(task).exists())
                with self.opener(self.truncated(len(self.body))):
                    self.local(task)
                self.assert_published(task)
        task = self.task(19)
        self.interrupt(task, 8)
        refused = mock.Mock(side_effect=urllib.error.HTTPError(task["url"], 403, "signature", {}, None))
        with self.opener(refused), self.assertRaisesRegex(pull.R2FastCopyRestart, "copy GET HTTP 403"):
            self.local(task)
        self.assertIsNone(self.resume_row(task))

    def test_tampered_partial_fails_rehash_and_restarts(self):
        task = self.task()
        self.interrupt(task, 8)
        with open(self.partial(task), "r+b") as tampered:
            tampered.write(b"X")
        # Model bit rot that kept size/times/inode: only the re-hash can notice.
        identity = json.dumps(pull.cleanup_identity(self.partial(task).stat()))
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET partial_identity=?", (identity,))
            self.inventory.db.commit()
        with self.opener(self.truncated(len(self.body))):
            self.local(task)
        self.assert_published(task)

    def test_nothing_publishes_with_a_wrong_digest(self):
        task = self.task()
        self.interrupt(task, 8)
        honest = self.body
        self.body = honest[:8] + b"Y" * (len(honest) - 8)
        with self.opener(self.ranged(8)), self.assertRaisesRegex(pull.R2FastCopyRestart, "copy resumed bytes mismatch"):
            self.local(task)
        self.assertFalse(self.path(task).exists())
        self.assertIsNone(self.resume_row(task))
        with self.opener(self.truncated(len(self.body))), self.assertRaises(pull.R2CopyBlocked) as blocked:
            self.local(task)
        self.assertEqual(blocked.exception.reason, pull.R2CopyBlockReason.CHECKSUM)
        self.assertFalse(self.path(task).exists())
        self.assertIsNone(self.resume_row(task))

    def test_straggler_cut_reports_batch_and_resumes_next_lease(self):
        fast, slow = self.task(1), self.task(2)
        self.patch("R2_FAST_COPY_STRAGGLER_SEC", 0.2)
        def trickle(request, timeout):
            if request.full_url != slow["url"]:
                return self.open(request, timeout)
            response = self.response(200, b"", {"Content-Length": str(len(self.body))})
            sent = 0
            def read1(n):
                nonlocal sent
                if sent:
                    time.sleep(0.1)
                step = 8 if not sent else 1
                block = self.body[sent:sent + step]
                sent += len(block)
                return block
            response.read1 = read1
            return response
        with self.opener(trickle):
            self.assertFalse(self.run_batch([fast, slow]))
        self.assertEqual(self.path(fast).read_bytes(), self.body)
        self.assertFalse(self.path(slow).exists())
        kept, digest = self.resume_row(slow)
        self.assertTrue(8 <= kept < len(self.body))
        self.assertEqual(digest, hashlib.sha256(self.body[:kept]).hexdigest())
        self.assertEqual(self.partial(slow).read_bytes(), self.body[:kept])
        results = self.calls[-1][1]["results"]
        self.assertEqual(results[1], {"id": slow["id"], "token": slow["token"]})
        self.assertEqual(results[0]["completion"], "downloaded")
        self.assertEqual(pull.R2_COPY_TELEMETRY.holds, {"copy straggler cut": 1})
        self.calls.clear()
        with self.opener(self.ranged(kept)):
            self.assertFalse(self.run_batch([slow]))
        self.assert_published(slow)
        self.assertEqual(self.calls[-1][1]["results"][0]["completion"], "downloaded")

    def run_batch(self, tasks, workers=2):
        reply = {"tasks": tasks, "workers": workers, "lease_expires_at": (datetime.datetime.now(datetime.timezone.utc)
                                                                          + datetime.timedelta(minutes=1)).isoformat()}
        control = SimpleNamespace(request_json=self.control)
        return pull.r2_fast_copy_batch(self.cfg, self.runtime, self.inventory, self.stop, control, reply, False)

    def control(self, operation, path, *, body):
        self.calls.append((operation, body))
        if operation is pull.R2CopyControlOperation.RESULT_BATCH:
            return {"verified": [r["id"] for r in body["results"] if r.get("completion")]}
        return {"ok": True}

    def test_delivery_copy_receipt_and_restart_without_raw_inventory(self):
        task = self.task()
        item = task["item"]
        item.update(kind="collated", relative_path="joined/folder/2/joined/2026-09-20/2_2026-09-20_hour_08_080000-080100.mp4",
                    object_key="joined/example/objects/" + item["sha256"] + ".mp4")
        task["clip"].update(item)
        with self.assertRaises(ValueError):
            pull.valid_r2_copy_task(task)
        self.patch("CLIENT_VERSION", pull.NAS_DELIVERY_COPY_VERSION)
        with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=self.open)):
            self.assertFalse(self.run_batch([task]))
        self.assertEqual(self.path(task).read_bytes(), self.body)
        self.assertFalse((self.path(task).parent / (self.path(task).name + ".stoarama.json")).exists())
        self.assertEqual(len(self.calls), 1)
        result = self.calls[0][1]["results"][0]
        self.assertEqual(result["completion"], "downloaded")
        self.assertEqual(result["delivery_receipt"]["identity"], pull.cleanup_identity(self.path(task).stat()))
        self.assertEqual(result["delivery_receipt"]["relative_path"], item["relative_path"])
        self.calls.clear()
        task["token"] = "a" * 48
        self.assertFalse(self.run_batch([task]))
        result = self.calls[0][1]["results"][0]
        self.assertEqual(result["completion"], "verified_in_place")
        self.assertEqual(result["committed_bytes"], 0)
        self.assertEqual(result["downloaded_bytes"], 0)
        self.path(task).write_bytes(b"conflicting user's file")
        self.calls.clear()
        self.run_batch([task])
        self.assertEqual(self.path(task).read_bytes(), b"conflicting user's file")

    def test_served_copy_binds_its_batch_and_only_the_served_release_takes_it(self):
        task = self.task()
        item = task["item"]
        item.update(kind="served", relative_path="joined/stitching-confident-repairs/folder/September/Sunday/2_hour_08_part_01.mp4",
                    object_key="experimental/stitching-confident-repairs/20261009/2/" + item["sha256"] + "/2_v799.mp4")
        task["clip"].update(item)
        self.patch("CLIENT_VERSION", pull.FLOOR_1TB_CLIENT_VERSION)
        with self.assertRaises(ValueError):
            pull.valid_r2_copy_task(task)
        self.patch("CLIENT_VERSION", pull.SERVED_COPY_CLIENT_VERSION)
        pull.valid_r2_copy_task(task)
        for key, path in [("experimental/other-lane/x/" + item["sha256"] + ".mp4", item["relative_path"]),
                          (item["object_key"], "joined/stitching-confident-repairs/../x.mp4"),
                          ("experimental/stitching-confident-repairs/x/" + "f" * 64 + ".mp4", item["relative_path"])]:
            bad = json.loads(json.dumps(task))
            bad["item"].update(object_key=key, relative_path=path)
            bad["clip"].update(bad["item"])
            with self.assertRaises(ValueError):
                pull.valid_r2_copy_task(bad)
        with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=self.open)):
            self.assertFalse(self.run_batch([task]))
        self.assertEqual(self.path(task).read_bytes(), self.body)
        result = self.calls[0][1]["results"][0]
        self.assertEqual(result["completion"], "downloaded")
        self.assertEqual(result["delivery_receipt"]["relative_path"], item["relative_path"])

    def test_hash_and_size_mismatches_refuse(self):
        for n, field, incorrect in [(1, "sha256", "f" * 64), (2, "size_bytes", len(self.body) - 1)]:
            task = self.task(n)
            task["item"][field] = incorrect
            with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=self.open)):
                with self.assertRaises(pull.R2CopyBlocked) as ex:
                    self.local(task)
            self.assertEqual(ex.exception.reason, pull.R2CopyBlockReason.CHECKSUM)
            self.assertFalse(self.path(task).exists())
            self.assertEqual(self.runtime.capacity_reserved_bytes, 0)

    def test_admission_resamples_when_a_reservation_is_released_meanwhile(self):
        # The NAS is sampled outside runtime.lock (a stalled mount must not block the
        # heartbeat). A copy that releases its reservation between that sample and the
        # lock would be counted twice, so the stale sample is discarded and re-read.
        floor = pull.R2_COPY_FLOOR + pull.R2_COPY_SPACE_GUARD + len(self.body)
        self.runtime.capacity_reserved_bytes = 1_000_000
        samples = []
        def sample(cfg):
            self.assertFalse(self.runtime.lock.locked())
            samples.append(1)
            if len(samples) == 1:
                # Stale: taken while the other copy still held its bytes, then it releases.
                self.runtime.release_storage_reservation(1_000_000)
                return {"available": True, "free_bytes": floor + 1_000_000}
            return {"available": True, "free_bytes": floor - 1}
        self.patch("storage_status", side_effect=sample)
        with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=self.open)):
            with self.assertRaisesRegex(pull.R2CopyHold, "copy free-space reserve"):
                self.local(self.task())
        self.assertEqual(len(samples), 2)
        self.assertEqual(self.runtime.capacity_reserved_bytes, 0)
        self.assertFalse(self.path(self.task()).exists())

    def test_publish_refuses_a_racing_final(self):
        task = self.task()
        def raced(request, timeout):
            self.path(task).write_bytes(b"existing user's footage")
            return self.open(request, timeout)
        with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=raced)):
            with self.assertRaises(OSError) as exc:
                self.local(task)
        self.assertEqual(exc.exception.errno, errno.EEXIST)
        self.assertEqual(self.path(task).read_bytes(), b"existing user's footage")

    def test_etag_failure_returns_lease_without_replay(self):
        task = self.task()
        failed = mock.Mock(side_effect=urllib.error.HTTPError(task["url"], 412, "changed", {}, None))
        with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=failed)):
            self.assertTrue(self.run_batch([task]))
        failed.assert_called_once()
        self.assertEqual(pull.R2_COPY_TELEMETRY.holds, {"copy GET HTTP 412": 1})
        self.assertFalse(self.path(task).exists())
        self.assertEqual(self.calls, [(pull.R2CopyControlOperation.RESULT_BATCH, {
            "free_bytes": 0, "results": [{"id": task["id"], "token": task["token"]}],
        })])

    def test_bounded_streams_exact_batch_and_telemetry(self):
        active, peak = 0, 0
        lock = threading.Lock()
        ready = threading.Barrier(2)
        tasks = [self.task(n) for n in range(1, 5)]

        def overlapping(request, timeout):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                ready.wait(timeout=2)
                return self.open(request, timeout)
            finally:
                with lock:
                    active -= 1

        before = pull.CLIENT_LOG_RING.seq
        with mock.patch.object(pull.urllib.request, "build_opener", return_value=SimpleNamespace(open=overlapping)):
            with mock.patch.object(pull, "r2_copy_hash", side_effect=AssertionError("fresh transfer re-read")):
                self.assertFalse(self.run_batch(tasks))
        self.assertEqual(peak, 2)
        status = pull.r2_copy_status(self.inventory)
        self.assertEqual(status["workers"], 2)
        self.assertEqual(status["bytes_per_sec"], round(4 * len(self.body) / pull.R2_COPY_RATE_WINDOW_SEC))
        self.assertEqual([entry[0] for entry in self.calls],
                         [pull.R2CopyControlOperation.INVENTORY, pull.R2CopyControlOperation.RESULT_BATCH])
        reports = self.calls[0][1]["files"]
        self.assertEqual(len(reports), 4)
        for task, report in zip(tasks, reports):
            self.assertEqual(self.path(task).read_bytes(), self.body)
            sidecar = Path(str(self.path(task)) + ".stoarama.json")
            self.assertEqual(report["sidecar_sha256"], hashlib.sha256(sidecar.read_bytes()).hexdigest())
            self.assertEqual(report["state"], "present")
        logs, _ = pull.CLIENT_LOG_RING.since(before)
        phases = {word: json.loads(message.split(" ", 4)[4]) for message in
                  [entry["message"] for entry in logs] if message.startswith("R2 fast copy ")
                  for word in [message.split(" ")[3]]}
        self.assertTrue({"get_first_byte_ms", "transfer_ms", "hash_ms", "file_fsync_ms",
                         "directory_fsync_ms", "publish_ms"} <= phases["item"].keys())
        self.assertIn("result_ms", phases["batch"])

    def test_lease_supplies_stream_count(self):
        for workers in (0, 33, "8", None):
            with self.subTest(workers=workers), self.assertRaisesRegex(pull.R2CopyHold, "invalid copy worker count"):
                self.run_batch([self.task()], workers)
        self.assertFalse(self.path(self.task()).exists())
        self.assertEqual(self.calls, [])

    def test_rate_window_forgets_old_transfers(self):
        telemetry = pull.R2CopyTelemetry()
        with mock.patch.object(pull.time, "monotonic", return_value=1000.0):
            telemetry.transferred(600)
        with mock.patch.object(pull.time, "monotonic", return_value=1000.0 + pull.R2_COPY_RATE_WINDOW_SEC - 1):
            telemetry.transferred(300)
            self.assertEqual(telemetry.bytes_per_sec(), round(900 / pull.R2_COPY_RATE_WINDOW_SEC))
        with mock.patch.object(pull.time, "monotonic", return_value=1001.0 + pull.R2_COPY_RATE_WINDOW_SEC):
            self.assertEqual(telemetry.bytes_per_sec(), 1)
        self.assertEqual(telemetry.downloaded, 900)

    def test_worker_configuration_and_lease_telemetry(self):
        with mock.patch.dict(os.environ, {"STOARAMA_R2_FAST_COPY_REREAD": "false"}):
            cfg = pull.Config()
        self.assertFalse(hasattr(cfg, "fast_copy_workers"))
        self.assertFalse(cfg.fast_copy_reread)

        def lease(operation, path, *, body):
            self.assertIs(operation, pull.R2CopyControlOperation.LEASE)
            self.stop.set()
            return {"tasks": []}

        control = mock.MagicMock()
        control.__enter__.return_value = SimpleNamespace(request_json=lease)
        before = pull.CLIENT_LOG_RING.seq
        self.patch("R2CopyControl", return_value=control)
        pull.r2_fast_copy_worker(cfg, self.runtime, self.inventory, self.stop)
        records, _ = pull.CLIENT_LOG_RING.since(before)
        self.assertTrue(any('R2 fast copy lease {"lease_ms":' in row["message"] for row in records))

    def test_backoff_and_group_sizes(self):
        for failures in range(1, 30):
            self.assertTrue(all(2 <= pull.r2_fast_copy_backoff(failures) <= 30 for _ in range(20)))
        self.assertEqual(pull.cleanup_execution_group_size(), 8)
        for version in (pull.KEEP20_CLEANUP_CLIENT_VERSION, pull.LOW_MEMORY_CLEANUP_CLIENT_VERSION):
            with mock.patch.object(pull, "CLIENT_VERSION", version):
                self.assertEqual(pull.cleanup_execution_group_size(), 1)

    def test_partial_changed_after_prefix_check_never_publishes(self):
        task = self.task()
        self.interrupt(task, 8)
        def tamper_then_serve(request, timeout):
            # The prefix already passed its check; the file changes under the GET.
            with open(self.partial(task), "r+b") as partial:
                partial.write(b"X")
            return self.ranged(8)(request, timeout)
        with self.opener(tamper_then_serve), self.assertRaisesRegex(pull.R2FastCopyRestart, "copy resumed bytes mismatch"):
            self.local(task)
        self.assertFalse(self.path(task).exists())
        self.assertIsNone(self.resume_row(task))
        with self.opener(self.truncated(len(self.body))):
            self.local(task)
        self.assert_published(task)

    def test_cut_needs_new_progress_so_a_slow_resume_cannot_livelock(self):
        # A resumed task whose pre-GET work outlasts the straggler window used to be
        # cut before its first block: zero progress, no backoff, forever.
        slow, fast = self.task(1), self.task(2)
        self.patch("R2_FAST_COPY_STRAGGLER_SEC", 0.2)
        self.interrupt(slow, 8)
        resume_point = pull.r2_fast_copy_resume_point
        def slow_resume_point(inventory, task, fd, guard):
            if task["id"] == slow["id"]:
                time.sleep(0.5)
            return resume_point(inventory, task, fd, guard)
        self.patch("r2_fast_copy_resume_point", side_effect=slow_resume_point)
        def trickle(request, timeout):
            if request.full_url != slow["url"]:
                return self.open(request, timeout)
            start = int(request.get_header("Range")[len("bytes="):-1])
            response = self.ranged(start)(request, timeout)
            sent = start
            def read1(n):
                nonlocal sent
                time.sleep(0.1)
                block = self.body[sent:sent + 1]
                sent += len(block)
                return block
            response.read1 = read1
            return response
        with self.opener(trickle):
            self.assertFalse(self.run_batch([slow, fast]))
            kept, _ = self.resume_row(slow)
            self.assertGreater(kept, 8)
            self.assertEqual(self.partial(slow).read_bytes(), self.body[:kept])
            # A batch with nothing completed has no straggler: a lone task runs to the end.
            self.calls.clear()
            self.assertFalse(self.run_batch([slow]))
        self.assert_published(slow)
        self.assertEqual(self.calls[-1][1]["results"][0]["completion"], "downloaded")

    def test_saving_progress_yields_to_cleanup_disk_priority(self):
        task = self.task()
        fsync = os.fsync
        def priority_free_fsync(fd):
            self.assertEqual(pull.NAS_COPY_PATHS.priority, 0)
            fsync(fd)
        def cleanup_starts_after_8_bytes(request, timeout):
            response = self.response(200, b"", {"Content-Length": str(len(self.body))})
            reads = iter([self.body[:8], b""])
            def read1(n):
                block = next(reads)
                if not block:
                    with pull.NAS_COPY_PATHS.condition:
                        pull.NAS_COPY_PATHS.priority += 1
                    threading.Timer(0.2, release).start()
                return block
            response.read1 = read1
            return response
        def release():
            with pull.NAS_COPY_PATHS.condition:
                pull.NAS_COPY_PATHS.priority -= 1
        ftruncate = os.ftruncate
        def cleanup_returns_between_trim_and_fsync(fd, length):
            ftruncate(fd, length)
            if length == 8:
                with pull.NAS_COPY_PATHS.condition:
                    pull.NAS_COPY_PATHS.priority += 1
                threading.Timer(0.2, release).start()
        with self.opener(cleanup_starts_after_8_bytes), mock.patch.object(pull.os, "fsync", side_effect=priority_free_fsync), \
                mock.patch.object(pull.os, "ftruncate", side_effect=cleanup_returns_between_trim_and_fsync):
            with self.assertRaisesRegex(pull.R2CopyHold, "copy GET truncated"):
                self.local(task)
        self.assertEqual(self.resume_row(task), (8, hashlib.sha256(self.body[:8]).hexdigest()))
        # Stopped while cleanup holds the disk: nothing is saved, the old row cannot match.
        def stop_during_cleanup(request, timeout):
            response = self.ranged(8)(request, timeout)
            reads = iter([self.body[8:12], b""])
            def read1(n):
                block = next(reads)
                if not block:
                    with pull.NAS_COPY_PATHS.condition:
                        pull.NAS_COPY_PATHS.priority += 1
                    self.stop.set()
                return block
            response.read1 = read1
            return response
        try:
            with self.opener(stop_during_cleanup), self.assertRaisesRegex(pull.R2CopyHold, "copy stopped"):
                self.local(task)
        finally:
            release()
        self.assertEqual(self.resume_row(task)[0], 8)
        self.assertEqual(len(self.partial(task).read_bytes()), 12)
        self.stop.clear()
        with self.opener(self.truncated(len(self.body))):
            self.local(task)
        self.assert_published(task)

    def test_verified_final_discards_only_a_partial_still_exactly_ours(self):
        ours, foreign = self.task(1), self.task(2)
        for task in (ours, foreign):
            self.interrupt(task, 8)
            self.path(task).write_bytes(self.body)
        # Something else replaced the second partial: it is not ours to touch.
        self.partial(foreign).unlink()
        self.partial(foreign).write_bytes(b"someone else's bytes")
        with self.opener(mock.Mock(side_effect=AssertionError("verified in place"))):
            _, _, committed = self.local(ours)
            self.assertEqual(committed, 0)
            self.assertFalse(self.partial(ours).exists())
            self.assertIsNone(self.resume_row(ours))
            with self.assertRaises(pull.R2CopyBlocked) as blocked:
                self.local(foreign)
        self.assertEqual(blocked.exception.reason, pull.R2CopyBlockReason.PARTIAL)
        self.assertEqual(self.partial(foreign).read_bytes(), b"someone else's bytes")
        self.assertIsNone(self.resume_row(foreign))
        for task in (ours, foreign):
            self.assertEqual(self.path(task).read_bytes(), self.body)

    def test_exact_partial_recovery_preserves_unowned_bytes_and_lost_receipt(self):
        task = self.task()
        item = task["item"]
        item.update(kind="served", relative_path="joined/stitching-confident-repairs/folder/September/Sunday/2_hour_08_part_01.mp4",
                    object_key="experimental/stitching-confident-repairs/20261009/2/" + item["sha256"] + "/2_v799.mp4")
        task["clip"].update(item)
        task["partial_recovery"] = True
        self.patch("CLIENT_VERSION", pull.SERVE_CHECK_CLIENT_VERSION)
        self.path(task).parent.mkdir(parents=True)
        old = self.partial(task)
        old.write_bytes(b"unowned pre-range bytes")
        before = old.stat()
        with self.inventory.lock, self.inventory.db:
            self.inventory.db.execute("INSERT INTO r2_copy_blocks VALUES(?,?,?)",
                                      (task["id"], task["token"], "partial_conflict"))
        self.assertIsNone(pull.r2_fast_copy_recovery_latch(self.inventory, task))
        with self.opener(self.open):
            self.local(task)
        self.assertEqual(self.path(task).read_bytes(), self.body)
        self.assertEqual(old.read_bytes(), b"unowned pre-range bytes")
        self.assertEqual(old.stat().st_ino, before.st_ino)
        self.assertEqual(old.stat().st_mtime_ns, before.st_mtime_ns)
        # The final is exact; replay does not examine or remove the old private name.
        with self.opener(mock.Mock(side_effect=AssertionError("verify only"))):
            self.local(task)
        self.assertTrue(old.exists())
        # A later latch is terminal, not the old one cleared by this recovery.
        with self.inventory.lock, self.inventory.db:
            self.inventory.db.execute("INSERT INTO r2_copy_blocks VALUES(?,?,?)",
                                      (task["id"], task["token"], "partial_conflict"))
        self.assertEqual(pull.r2_fast_copy_recovery_latch(self.inventory, task), "partial_conflict")

    def test_recovery_refused_resume_preserves_ownership_and_retries(self):
        task = self.task()
        item = task["item"]
        item.update(kind="served", relative_path="joined/stitching-confident-repairs/folder/September/Sunday/2_hour_08_part_01.mp4",
                    object_key="experimental/stitching-confident-repairs/20261009/2/" + item["sha256"] + "/2_v799.mp4")
        task["clip"].update(item)
        task["partial_recovery"] = True
        self.patch("CLIENT_VERSION", pull.SERVE_CHECK_CLIENT_VERSION)
        self.path(task).parent.mkdir(parents=True)
        old = self.partial(task)
        old.write_bytes(b"old unowned bytes")
        # A missing old latch (e.g. a rebuilt inventory) is not a new conflict.
        self.assertIsNone(pull.r2_fast_copy_recovery_latch(self.inventory, task))
        # Crash after exclusive create but before durable ownership: never
        # touch that orphan; a retry chooses a fresh private name.
        with mock.patch.object(pull, "r2_fast_copy_bind", side_effect=RuntimeError("simulated crash")), \
             self.assertRaisesRegex(RuntimeError, "simulated crash"):
            self.local(task)
        orphans = list(self.path(task).parent.glob(".*-recovery-*.part"))
        self.assertEqual(len(orphans), 1)
        orphan = orphans[0]
        before = orphan.stat()
        with self.opener(self.truncated(8)), self.assertRaisesRegex(pull.R2CopyHold, "copy GET truncated"):
            self.local(task)
        saved = pull.r2_fast_copy_row(self.inventory, task["id"])
        claimed = self.path(task).parent / saved[8]
        self.assertNotEqual(claimed, orphan)
        self.assertEqual(claimed.read_bytes(), self.body[:8])
        refused = mock.Mock(side_effect=urllib.error.HTTPError(task["url"], 403, "signature", {}, None))
        with self.opener(refused), self.assertRaises(pull.R2FastCopyRestart):
            self.local(task)
        saved_after = pull.r2_fast_copy_row(self.inventory, task["id"])
        self.assertEqual(saved_after[8], saved[8])
        self.assertEqual(saved_after[4], 0)
        with self.opener(self.open):
            self.local(task)
        self.assertEqual(self.path(task).read_bytes(), self.body)
        self.assertEqual(old.read_bytes(), b"old unowned bytes")
        self.assertEqual(orphan.stat().st_ino, before.st_ino)
        self.assertEqual(orphan.stat().st_mtime_ns, before.st_mtime_ns)
        self.assertFalse(claimed.exists())

    def test_interrupted_readback_verifies_locally_next_lease(self):
        task = self.task()
        self.interrupt(task, 8)
        rehash = pull.r2_copy_hash
        with self.opener(self.ranged(8)), mock.patch.object(
                pull, "r2_copy_hash", side_effect=[pull.R2CopyHold("copy stopped or lease expired"), rehash]):
            with self.assertRaisesRegex(pull.R2CopyHold, "copy stopped or lease expired"):
                self.local(task)
        self.assertEqual(self.resume_row(task), (len(self.body), hashlib.sha256(self.body).hexdigest()))
        self.assertEqual(self.partial(task).read_bytes(), self.body)
        self.inventory.fast_copy_digests.clear()  # A restarted process re-hashes.
        with self.opener(mock.Mock(side_effect=AssertionError("complete partial re-downloaded"))):
            _, _, committed = self.local(task)
        self.assertEqual(committed, len(self.body))
        self.assert_published(task)

    def test_resume_on_server_errors_keeps_prefix_and_restarts_only_on_4xx(self):
        for n, code in enumerate((503, 500, 429, 412, 416, 404), 1):
            with self.subTest(code=code):
                task = self.task(n)
                self.interrupt(task, 8)
                failed = mock.Mock(side_effect=urllib.error.HTTPError(task["url"], code, "x", {}, None))
                with self.opener(failed), self.assertRaisesRegex(pull.R2CopyHold, "copy GET HTTP %d" % code) as held:
                    self.local(task)
                if code >= 500 or code == 429:
                    self.assertNotIsInstance(held.exception, pull.R2FastCopyRestart)
                    self.assertEqual(self.resume_row(task)[0], 8)
                    self.assertEqual(self.partial(task).read_bytes(), self.body[:8])
                else:
                    self.assertIsInstance(held.exception, pull.R2FastCopyRestart)
                    self.assertIsNone(self.resume_row(task))

    def test_reset_must_fsync_before_forgetting_its_claim(self):
        task = self.task()
        self.interrupt(task, 8)
        fsync = os.fsync
        def fail_reset(fd):
            info = os.fstat(fd)
            if pull.stat_module.S_ISREG(info.st_mode) and info.st_size == 0:
                raise OSError(errno.EIO, "reset durability failed")
            return fsync(fd)
        with self.opener(self.ranged(8, status=200, body=self.body)), mock.patch.object(pull.os, "fsync", side_effect=fail_reset):
            with self.assertRaisesRegex(OSError, "reset durability failed"):
                self.local(task)
        self.assertIsNotNone(self.resume_row(task))
        self.assertEqual(self.partial(task).read_bytes(), b"")
        with self.opener(self.open):
            self.local(task)
        self.assert_published(task)

    def test_publish_and_verified_final_discard_keep_claim_until_directory_fsync(self):
        for n, in_place in enumerate((False, True), 1):
            with self.subTest(in_place=in_place):
                task = self.task(n)
                self.path(task).parent.mkdir(parents=True, exist_ok=True)
                if in_place:
                    self.interrupt(task, 8)
                    self.path(task).write_bytes(self.body)
                fsync = os.fsync
                def fail_dir(fd):
                    if (pull.stat_module.S_ISDIR(os.fstat(fd).st_mode)
                            and self.path(task).exists() and not self.partial(task).exists()):
                        raise OSError(errno.EIO, "directory durability failed")
                    return fsync(fd)
                with self.opener(self.open), mock.patch.object(pull.os, "fsync", side_effect=fail_dir):
                    with self.assertRaisesRegex(OSError, "directory durability failed"):
                        self.local(task)
                self.assertEqual(self.path(task).read_bytes(), self.body)
                self.assertIsNotNone(self.resume_row(task))
                with self.opener(mock.Mock(side_effect=AssertionError("verified in place"))):
                    self.local(task)
                self.assert_published(task)

    def test_expiry_keeps_claim_until_unlink_is_durable(self):
        task = self.task()
        self.interrupt(task, 8)
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET kept_at=?",
                                      (time.time() - pull.R2_FAST_COPY_RESUME_DAYS * 86400 - 1,))
            self.inventory.db.commit()
        fsync = os.fsync
        def fail_dir(fd):
            if pull.stat_module.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError(errno.EIO, "directory durability failed")
            return fsync(fd)
        with mock.patch.object(pull.os, "fsync", side_effect=fail_dir):
            pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        self.assertFalse(self.partial(task).exists())
        self.assertIsNotNone(self.resume_row(task))
        pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        self.assertIsNone(self.resume_row(task))

    def test_fresh_copy_held_before_publish_has_a_durable_full_prefix(self):
        task = self.task()
        namespace = pull.r2_copy_namespace
        def hold_publish(parent, guard, mutate):
            if mutate.__name__ == "publish":
                raise pull.R2CopyHold("copy namespace yields to cleanup")
            return namespace(parent, guard, mutate)
        with self.opener(self.open), mock.patch.object(pull, "r2_copy_namespace", side_effect=hold_publish):
            with self.assertRaisesRegex(pull.R2CopyHold, "copy namespace yields to cleanup"):
                self.local(task)
        self.assertEqual(self.partial(task).read_bytes(), self.body)
        self.assertEqual(self.resume_row(task), (len(self.body), hashlib.sha256(self.body).hexdigest()))
        self.assertFalse(self.path(task).exists())
        with self.opener(lambda *_a, **_kw: self.fail("durable full prefix should verify locally")):
            self.local(task)
        self.assert_published(task)

    def test_claim_before_first_write_survives_a_hard_kill_and_expiry(self):
        task = self.task()
        class HardKill(BaseException):
            pass
        def die(request, timeout):
            response = self.response(200, b"", {"Content-Length": str(len(self.body))})
            reads = iter([self.body[:8], HardKill()])
            def read1(n):
                value = next(reads)
                if isinstance(value, BaseException):
                    raise value
                return value
            response.read1 = read1
            return response
        with self.opener(die), self.assertRaises(HardKill):
            self.local(task)
        self.assertEqual(self.partial(task).read_bytes(), self.body[:8])
        self.assertEqual(self.resume_row(task)[0], 0)
        # Expiry cannot unlink the changed file, but must retain its ownership
        # proof, so a later lease need not mistake our interrupted write for a
        # foreign file. Clearing the cache simulates a new process.
        self.inventory.fast_copy_digests.clear()
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET kept_at=?",
                                      (time.time() - pull.R2_FAST_COPY_RESUME_DAYS * 86400 - 1,))
            self.inventory.db.commit()
        pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        self.assertEqual(self.resume_row(task)[0], 0)
        self.assertEqual(self.partial(task).read_bytes(), self.body[:8])
        with self.opener(self.open):
            self.local(task)
        self.assert_published(task)

    def test_fresh_get_stopped_while_cleanup_has_priority_keeps_owner(self):
        task = self.task()
        def stopped(request, timeout):
            response = self.response(200, b"", {"Content-Length": str(len(self.body))})
            reads = iter([self.body[:8], b""])
            def read1(n):
                block = next(reads)
                if not block:
                    with pull.NAS_COPY_PATHS.condition:
                        pull.NAS_COPY_PATHS.priority += 1
                    self.stop.set()
                return block
            response.read1 = read1
            return response
        try:
            with self.opener(stopped), self.assertRaisesRegex(pull.R2CopyHold, "copy stopped"):
                self.local(task)
        finally:
            with pull.NAS_COPY_PATHS.condition:
                pull.NAS_COPY_PATHS.priority -= 1
                pull.NAS_COPY_PATHS.condition.notify_all()
            self.stop.clear()
        self.assertEqual(self.resume_row(task)[0], 0)
        self.assertEqual(self.partial(task).read_bytes(), self.body[:8])
        with self.opener(self.open):
            self.local(task)
        self.assert_published(task)

    def test_interrupted_reset_does_not_forget_ownership_before_truncate(self):
        task = self.task()
        self.interrupt(task, 8)
        self.etag = '"etag-456"'
        task.update(etag="etag-456", headers={"If-Match": [self.etag]})
        guard = SimpleNamespace(disk=mock.Mock(side_effect=pull.R2CopyHold("copy stopped")))
        with open(self.partial(task), "r+b") as fd:
            with self.assertRaisesRegex(pull.R2CopyHold, "copy stopped"):
                pull.r2_fast_copy_resume_point(self.inventory, task, fd.fileno(), guard)
        self.assertEqual(self.resume_row(task)[0], 8)
        self.assertEqual(self.partial(task).read_bytes(), self.body[:8])
        with self.opener(self.open):
            self.local(task)
        self.assert_published(task)

    def test_concurrent_prefix_keeps_cannot_exceed_the_retention_cap(self):
        self.patch("R2_FAST_COPY_RESUME_MAX_BYTES", 12)
        barrier = threading.Barrier(2)
        guard = SimpleNamespace(cleanup_first=lambda: barrier.wait(timeout=5))
        def keep(task):
            path = self.partial(task)
            path.parent.mkdir(parents=True, exist_ok=True)
            with open(path, "w+b") as fd:
                fd.write(self.body[:8])
                fd.flush()
                return pull.r2_fast_copy_keep(self.inventory, task, fd.fileno(), 8,
                                              hashlib.sha256(self.body[:8]), guard)
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            results = list(pool.map(keep, [self.task(1), self.task(2)]))
        self.assertEqual(sorted(results), [False, True])
        with self.inventory.lock:
            self.assertEqual(self.inventory.db.execute(
                "SELECT sum(partial_bytes) FROM r2_fast_copy_resume").fetchone()[0], 8)

    def test_expired_replaced_parent_and_busy_path_do_not_block_other_rows(self):
        tasks = [self.task(n) for n in range(1, 4)]
        for n, task in enumerate(tasks):
            relative = "p-%d/clip.mp4" % n
            task["item"]["relative_path"] = task["clip"]["relative_path"] = relative
            self.interrupt(task, 8)
        old, busy, free = tasks
        old_dir = self.partial(old).parent
        moved = old_dir.with_name("moved")
        old_dir.rename(moved)
        old_dir.write_bytes(b"unrelated file")
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET kept_at=?",
                                      (time.time() - pull.R2_FAST_COPY_RESUME_DAYS * 86400 - 1,))
            self.inventory.db.commit()
        with pull.NAS_COPY_PATHS.own(busy["item"]["relative_path"]):
            pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        self.assertIsNone(self.resume_row(old))
        self.assertEqual(old_dir.read_bytes(), b"unrelated file")
        self.assertEqual((moved / self.partial(old).name).read_bytes(), self.body[:8])
        self.assertIsNotNone(self.resume_row(busy))
        self.assertEqual(self.partial(busy).read_bytes(), self.body[:8])
        self.assertIsNone(self.resume_row(free))
        self.assertFalse(self.partial(free).exists())

    def test_expiry_releases_stale_owned_prefix_budget_without_unlinking(self):
        task = self.task()
        self.interrupt(task, 8)
        with self.partial(task).open("ab") as fd:
            fd.write(self.body[8:12])  # Interrupted resumed GET's unrecorded tail.
            fd.flush()
            os.fsync(fd.fileno())
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET kept_at=?",
                                      (time.time() - pull.R2_FAST_COPY_RESUME_DAYS * 86400 - 1,))
            self.inventory.db.commit()
        pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        self.assertEqual(self.resume_row(task), (0, hashlib.sha256().hexdigest()))
        self.assertNotIn(task["id"], self.inventory.fast_copy_digests)
        self.assertEqual(self.partial(task).read_bytes(), self.body[:12])
        with self.opener(self.open):
            self.local(task)
        self.assert_published(task)

    def test_malformed_expired_resume_identity_never_unlinks_its_file(self):
        task = self.task()
        self.interrupt(task, 8)
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET kept_at=?,partial_identity=?",
                                      (time.time() - pull.R2_FAST_COPY_RESUME_DAYS * 86400 - 1, "bad"))
            self.inventory.db.commit()
        pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        self.assertIsNone(self.resume_row(task))
        self.assertEqual(self.partial(task).read_bytes(), self.body[:8])

    def test_straggler_without_retention_capacity_finishes_instead_of_restarting(self):
        fast, slow = self.task(1), self.task(2)
        self.patch("R2_FAST_COPY_RESUME_MAX_BYTES", 0)
        self.patch("R2_FAST_COPY_STRAGGLER_SEC", 0.05)
        def trickle(request, timeout):
            if request.full_url != slow["url"]:
                return self.open(request, timeout)
            response = self.response(200, b"", {"Content-Length": str(len(self.body))})
            sent = 0
            def read1(n):
                nonlocal sent
                time.sleep(0.05)
                block = self.body[sent:sent + 1]
                sent += len(block)
                return block
            response.read1 = read1
            return response
        with self.opener(trickle):
            self.assertFalse(self.run_batch([fast, slow]))
        self.assert_published(fast)
        self.assert_published(slow)

    def test_absent_final_does_not_truncate_a_replaced_resume_inode(self):
        task = self.task()
        self.interrupt(task, 8)
        previous = self.partial(task).with_name("previous.part")
        self.partial(task).rename(previous)
        self.partial(task).write_bytes(b"foreign bytes")
        with self.opener(mock.Mock(side_effect=AssertionError("foreign partial must not be opened for GET"))):
            with self.assertRaises(pull.R2CopyBlocked) as blocked:
                self.local(task)
        self.assertEqual(blocked.exception.reason, pull.R2CopyBlockReason.PARTIAL)
        self.assertEqual(previous.read_bytes(), self.body[:8])
        self.assertEqual(self.partial(task).read_bytes(), b"foreign bytes")
        self.assertFalse(self.path(task).exists())

    def test_retained_prefix_bytes_are_bounded_and_old_rows_expire(self):
        old, replaced, fresh = self.task(1), self.task(2), self.task(3)
        for task in (old, replaced, fresh):
            self.interrupt(task, 8)
        self.partial(replaced).unlink()
        self.partial(replaced).write_bytes(b"someone else's bytes")
        with self.inventory.lock:
            self.inventory.db.execute("UPDATE r2_fast_copy_resume SET kept_at=? WHERE item_id IN (?,?)",
                                      (time.time() - pull.R2_FAST_COPY_RESUME_DAYS * 86400 - 1, old["id"], replaced["id"]))
            self.inventory.db.commit()
        pull.r2_fast_copy_expire(self.cfg, self.runtime, self.inventory, self.stop)
        with self.inventory.lock:
            ids = [row[0] for row in self.inventory.db.execute("SELECT item_id FROM r2_fast_copy_resume")]
        self.assertEqual(ids, [fresh["id"]])
        self.assertEqual(set(self.inventory.fast_copy_digests), {fresh["id"]})
        self.assertFalse(self.partial(old).exists())
        self.assertEqual(self.partial(replaced).read_bytes(), b"someone else's bytes")
        # Forgetting a stale binding during expiry must not turn its foreign
        # nonempty file into a truncatable partial on a later lease.
        with self.opener(mock.Mock(side_effect=AssertionError("unrecorded partial must not download"))):
            with self.assertRaises(pull.R2CopyBlocked) as blocked:
                self.local(replaced)
        self.assertEqual(blocked.exception.reason, pull.R2CopyBlockReason.PARTIAL)
        self.assertEqual(self.partial(replaced).read_bytes(), b"someone else's bytes")
        self.assertEqual(self.partial(fresh).read_bytes(), self.body[:8])
        # Past the bound a failed GET keeps nothing and empties its own partial.
        self.patch("R2_FAST_COPY_RESUME_MAX_BYTES", 12)
        over = self.task(4)
        with self.opener(self.truncated(8)), self.assertRaisesRegex(pull.R2CopyHold, "copy GET truncated"):
            self.local(over)
        self.assertIsNone(self.resume_row(over))
        self.assertEqual(self.partial(over).read_bytes(), b"")
        self.assertEqual(self.resume_row(fresh)[0], 8)

if __name__ == "__main__":
    unittest.main()
