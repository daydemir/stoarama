"""Step tracing and stall watchdog: local-only diagnostics, no behavior change."""

import collections
import hashlib
import io
import json
import threading
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
import tempfile

import test_stoarama_pull as support

pull = support.pull


def payloads(messages):
    """Parse only the typed stall watchdog lines out of captured log calls."""
    return [json.loads(message.split(" ", 2)[2]) for message in messages
            if message.startswith("stall watchdog ")]


class PhaseTrackerTests(unittest.TestCase):
    def setUp(self):
        self.tracker = pull.PhaseTracker(watch_sec=60)

    def scope(self, lane, step):
        return pull.phase_scope(lane, step, tracker=self.tracker)

    def top(self):
        return self.tracker.entries[threading.get_ident()]["stack"][-1]

    def test_nested_scopes_restore_the_enclosing_phase(self):
        with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM):
            stack = self.tracker.entries[threading.get_ident()]["stack"]
            self.assertEqual([(f["lane"], f["step"]) for f in stack], [("copy", "copy_item")])
            with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_GET_TRANSFER):
                stack = self.tracker.entries[threading.get_ident()]["stack"]
                self.assertEqual([(f["lane"], f["step"]) for f in stack],
                                 [("copy", "copy_item"), ("copy", "copy_get_transfer")])
                # The nested step records its typed parents, never wall time.
                self.assertEqual(stack[-1]["parents"], (("copy", "copy_item"),))
            stack = self.tracker.entries[threading.get_ident()]["stack"]
            self.assertEqual([(f["lane"], f["step"]) for f in stack], [("copy", "copy_item")])
        self.assertNotIn(threading.get_ident(), self.tracker.entries)

    def test_parent_chain_is_bounded_and_typed(self):
        with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM):
            with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_PUBLISH):
                with self.scope(pull.TraceLane.INVENTORY, pull.TraceStep.INVENTORY_LOCK_WAIT):
                    parents = self.top()["parents"]
                    # The actual inventory wait inside publish identifies the
                    # real phase chain, lane + step only.
                    self.assertEqual(parents, (("copy", "copy_item"), ("copy", "copy_publish")))
                    self.assertLessEqual(len(parents), pull.STALL_PHASE_PARENTS_MAX)

    def test_exception_and_error_exit_leave_no_residue(self):
        with self.assertRaises(RuntimeError):
            with self.scope(pull.TraceLane.INVENTORY, pull.TraceStep.INVENTORY_COMMIT):
                raise RuntimeError("boom")
        self.assertEqual(self.tracker.entries, {})
        self.assertEqual(list(self.tracker.completed), [])

    def test_ordinary_short_step_is_never_reported(self):
        with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_FSYNC):
            pass
        self.assertEqual(pull.stall_trace_report(self.tracker), [])
        self.assertEqual(list(self.tracker.completed), [])

    def test_stuck_phase_reports_once_with_bounded_typed_fields(self):
        with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_GET_FIRST_BYTE):
            started = self.top()["since"]
            reports = pull.stall_trace_report(self.tracker, threshold=1, now=started + 5)
            self.assertEqual(len(reports), 1)
            payload = reports[0]
            self.assertEqual(payload["event"], "stuck_phase")
            self.assertEqual((payload["lane"], payload["step"]), ("copy", "copy_get_first_byte"))
            self.assertEqual(payload["elapsed_ms"], 5000)
            self.assertEqual(payload["threshold_ms"], 1000)
            self.assertIsInstance(payload["thread_id"], int)
            self.assertEqual(payload["parent_phases"], [])
            for frame in payload["frames"]:
                self.assertEqual(set(frame), {"function", "line"})
            self.assertEqual(pull.stall_trace_report(self.tracker, threshold=1, now=started + 9), [])

    def test_broad_inventory_sweeps_are_tracing_only_not_stuck(self):
        for step in (pull.TraceStep.INVENTORY_SCAN, pull.TraceStep.INVENTORY_SYNC):
            with self.scope(pull.TraceLane.INVENTORY, step):
                started = self.top()["since"]
                self.assertEqual(pull.stall_trace_report(self.tracker, threshold=1, now=started + 10000), [])
        self.assertEqual(list(self.tracker.completed), [])

    def test_copy_item_is_the_watchable_fallback(self):
        with self.scope(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM):
            started = self.top()["since"]
            self.assertEqual(len(pull.stall_trace_report(self.tracker, threshold=1, now=started + 5)), 1)

    def test_completed_slow_phase_is_recorded_even_without_watchdog(self):
        tracker = pull.PhaseTracker(watch_sec=0)
        with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_PUBLISH, tracker=tracker):
            pass
        completed = pull.stall_trace_report(tracker)
        self.assertEqual(len(completed), 1)
        self.assertEqual((completed[0]["event"], completed[0]["step"]), ("slow_phase", "copy_publish"))
        self.assertGreaterEqual(completed[0]["elapsed_ms"], 0)
        self.assertEqual(list(tracker.completed), [])

    def test_nested_timing_never_makes_the_parent_stuck(self):
        # The parent starts, a long nested step runs, and only afterwards is the
        # parent checked: its continuous span resumed at the nested exit.
        tracker = pull.PhaseTracker(watch_sec=0.05)
        with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM, tracker=tracker):
            time.sleep(0.08)
            with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_FSYNC, tracker=tracker):
                time.sleep(0.08)
            frame = tracker.entries[threading.get_ident()]["stack"][-1]
            # The parent's clock restarted at the nested exit, so it is not
            # reported from the nested wall time.
            self.assertLess(tracker.now() - frame["since"], 0.05)
            reports = pull.stall_trace_report(tracker, threshold=0.05)
        completed = [r["step"] for r in reports if r["event"] == "slow_phase"]
        # The long span was recorded when the nested step began (before the
        # pause), never charged twice to the parent after it resumed.
        self.assertIn("copy_item", completed)
        self.assertNotIn("copy_item", [r["step"] for r in pull.stall_trace_report(tracker, threshold=0.05)])

    def test_registry_drops_a_thread_after_its_outermost_scope(self):
        with self.scope(pull.TraceLane.HEARTBEAT, pull.TraceStep.HEARTBEAT_STORAGE):
            self.assertEqual(len(self.tracker.entries), 1)
        self.assertEqual(self.tracker.entries, {})

    def test_old_spell_cannot_claim_next_outermost_scope(self):
        clock = [0.0]
        tracker = pull.PhaseTracker(watch_sec=120)
        tracker.now = lambda: clock[0]
        with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM, tracker=tracker):
            clock[0] = 130.0
            stale = tracker.stuck(130.0, 120)[0]
        with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM, tracker=tracker):
            self.assertFalse(tracker.claim(stale["ident"], stale["spell"]))
            clock[0] = 260.0
            self.assertEqual(len([r for r in pull.stall_trace_report(tracker, now=260.0)
                                  if r["event"] == "stuck_phase"]), 1)

    def test_resumed_parent_starts_a_new_spell_and_reports_again(self):
        # Parent is stuck and reported, a nested hash runs and ends (restoring a
        # fresh continuous clock), and the resumed parent is stuck again: that
        # resumed span is a new spell and must be reported. A snapshot taken
        # before the nested step must not claim the resumed parent.
        clock = [0.0]
        tracker = pull.PhaseTracker(watch_sec=120)
        tracker.now = lambda: clock[0]
        parent = pull.phase_begin(pull.TraceLane.COPY, pull.TraceStep.COPY_ITEM, tracker=tracker)
        try:
            clock[0] = 130.0
            stale = tracker.stuck(130.0, 120)
            self.assertEqual([(s["lane"], s["step"]) for s in stale], [("copy", "copy_item")])
            first = pull.stall_trace_report(tracker, threshold=120, now=130.0)
            self.assertEqual([p["event"] for p in first], ["stuck_phase"])

            clock[0] = 140.0
            nested = pull.phase_begin(pull.TraceLane.COPY, pull.TraceStep.COPY_GET_HASH, tracker=tracker)
            clock[0] = 240.0
            pull.phase_end(nested, tracker=tracker)

            # The stale snapshot's spell belongs to the span that ended at the
            # nested begin; it can no longer claim the resumed parent.
            self.assertFalse(tracker.claim(stale[0]["ident"], stale[0]["spell"]))

            clock[0] = 840.0
            resumed = pull.stall_trace_report(tracker, threshold=120, now=840.0)
            stuck = [p for p in resumed if p["event"] == "stuck_phase"]
            self.assertEqual(len(stuck), 1)
            self.assertEqual((stuck[0]["lane"], stuck[0]["step"]), ("copy", "copy_item"))
            self.assertEqual(stuck[0]["elapsed_ms"], 600000)
            # Once per spell: the same resumed span never reports twice.
            self.assertEqual(pull.stall_trace_report(tracker, threshold=120, now=900.0), [])
        finally:
            pull.phase_end(parent, tracker=tracker)


class InventoryLockTests(unittest.TestCase):
    def setUp(self):
        self.inventory = SimpleNamespace(lock=threading.RLock())

    def lock(self):
        return pull.traced_inventory_lock(self.inventory)

    def test_inventory_lock_stays_the_original_rlock(self):
        self.assertIs(type(self.inventory.lock), type(threading.RLock()))

    def test_wait_then_held_phases_and_reentrancy(self):
        with self.lock():
            stack = pull.TRACE.entries[threading.get_ident()]["stack"]
            self.assertEqual((stack[-1]["lane"], stack[-1]["step"]), ("inventory", "inventory_lock_held"))
            depth = len(stack)
            with self.lock():
                # Reentrant use is the RLock's own recursion: it is held at once
                # and only adds a nested typed frame.
                self.assertEqual(len(pull.TRACE.entries[threading.get_ident()]["stack"]), depth + 1)
            self.assertEqual(pull.TRACE.entries[threading.get_ident()]["stack"][-1]["step"],
                             "inventory_lock_held")
        self.assertEqual(pull.TRACE.entries, {})

    def test_actual_blocked_waiter_reports_the_wait(self):
        holder_entered = threading.Event()
        release = threading.Event()
        waiter_done = threading.Event()

        def holder():
            with self.lock():
                holder_entered.set()
                release.wait(10)

        def waiter():
            with self.lock():
                waiter_done.set()

        holder_thread = threading.Thread(target=holder)
        holder_thread.start()
        self.assertTrue(holder_entered.wait(5))
        waiter_thread = threading.Thread(target=waiter)
        waiter_thread.start()
        seen = None
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and seen is None:
                for entry in list(pull.TRACE.entries.values()):
                    stack = entry["stack"]
                    if stack and (stack[-1]["lane"], stack[-1]["step"]) == ("inventory", "inventory_lock_wait"):
                        seen = stack[-1]
                if seen is None:
                    time.sleep(0.005)
            # The waiter is genuinely blocked: it has no held phase yet.
            self.assertIsNotNone(seen)
            self.assertFalse(waiter_done.is_set())
        finally:
            release.set()
            holder_thread.join(10)
            waiter_thread.join(10)
        self.assertIsNotNone(seen)
        self.assertTrue(waiter_done.is_set())
        self.assertEqual(pull.TRACE.entries, {})

    def test_holder_and_waiter_traces_are_distinct(self):
        holder_entered = threading.Event()
        release = threading.Event()

        def holder():
            with self.lock():
                holder_entered.set()
                release.wait(2)

        thread = threading.Thread(target=holder)
        thread.start()
        try:
            self.assertTrue(holder_entered.wait(2))
            holder_phase = [e["stack"][-1]["step"] for e in pull.TRACE.entries.values()]
            self.assertEqual(holder_phase, ["inventory_lock_held"])
        finally:
            release.set()
            thread.join(2)

    def test_recovered_wait_is_recorded_list_on_completed(self):
        # A blocked waiter whose watchdog never polled still records its long
        # wait once it is handed the lock: a delay stays evident after recovery.
        tracker = pull.PhaseTracker(watch_sec=0.02)
        inventory = SimpleNamespace(lock=threading.RLock())
        holding = threading.Event()
        release = threading.Event()
        done = threading.Event()

        def holder():
            with pull.traced_inventory_lock(inventory):
                holding.set()
                release.wait(2)

        def waiter():
            self.assertTrue(holding.wait(2))
            with pull.traced_inventory_lock(inventory):
                done.set()

        with mock.patch.object(pull, "TRACE", tracker):
            holder_thread = threading.Thread(target=holder)
            waiter_thread = threading.Thread(target=waiter)
            holder_thread.start()
            self.assertTrue(holding.wait(2))
            waiter_thread.start()
            time.sleep(0.06)  # a real blocked wait, no watchdog running
            release.set()
            holder_thread.join(2)
            waiter_thread.join(2)
        self.assertTrue(done.is_set())
        completed = list(tracker.completed)
        self.assertTrue(any(c["event"] == "slow_phase" and c["step"] == "inventory_lock_wait"
                            for c in completed), completed)

    def test_error_cleanup_leaks_no_registry_entry(self):
        inventory = SimpleNamespace(lock=threading.RLock())
        with self.assertRaises(RuntimeError):
            with pull.traced_inventory_lock(inventory):
                raise RuntimeError("boom")
        self.assertEqual(pull.TRACE.entries, {})
        # The actual lock is released, so a later acquire is immediate.
        self.assertTrue(inventory.lock.acquire(False))
        inventory.lock.release()


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        self.logs = []
        patch = mock.patch.object(pull, "log", side_effect=lambda level, message: self.logs.append(message))
        patch.start()
        self.addCleanup(patch.stop)

    def test_stop_event_ends_watchdog_and_no_false_alarm_when_idle(self):
        tracker = pull.PhaseTracker(watch_sec=120)
        stop = threading.Event()
        thread = threading.Thread(target=pull.stall_watchdog_loop,
                                  args=(tracker, stop), kwargs={"interval": 0.01, "threshold": 120})
        thread.start()
        time.sleep(0.05)
        stop.set()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.logs, [])

    def test_watchdog_delayed_start_reports_the_scheduling_delay(self):
        tracker = pull.PhaseTracker(watch_sec=0.01)
        stop = threading.Event()
        mark = pull.phase_begin(pull.TraceLane.COPY, pull.TraceStep.COPY_SIDECAR, tracker=tracker)
        thread = threading.Thread(target=pull.stall_watchdog_loop,
                                  args=(tracker, stop), kwargs={"interval": 0.01, "threshold": 0})
        try:
            time.sleep(0.05)
            thread.start()
            deadline = time.monotonic() + 2
            while not self.logs and time.monotonic() < deadline:
                time.sleep(0.01)
        finally:
            stop.set()
            thread.join(2)
            pull.phase_end(mark, tracker=tracker)
        reports = payloads(self.logs)
        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0]["event"], "stuck_phase")
        self.assertEqual(reports[0]["step"], "copy_sidecar")
        self.assertGreaterEqual(reports[0]["watchdog_delay_ms"], 0)

    def test_completed_slow_phase_keeps_delay_evidence_without_a_stuck_line(self):
        tracker = pull.PhaseTracker(watch_sec=0)
        with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_FSYNC, tracker=tracker):
            pass
        stop = threading.Event()
        thread = threading.Thread(target=pull.stall_watchdog_loop,
                                  args=(tracker, stop), kwargs={"interval": 0.01, "threshold": 0})
        thread.start()
        deadline = time.monotonic() + 2
        while not self.logs and time.monotonic() < deadline:
            time.sleep(0.01)
        stop.set()
        thread.join(2)
        reports = payloads(self.logs)
        self.assertEqual([r["event"] for r in reports], ["slow_phase"])
        self.assertNotIn("watchdog_delay_ms", reports[0])

    def test_watchdog_report_contains_no_secret_or_raw_path(self):
        tracker = pull.PhaseTracker(watch_sec=0.01)
        with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_SIDECAR, tracker=tracker):
            reports = pull.stall_trace_report(tracker, threshold=0)
        self.assertEqual(len(reports), 1)
        text = json.dumps(reports[0])
        self.assertNotIn("/Users/", text)
        self.assertNotIn("token", text.lower())
        self.assertNotIn("Authorization", text)

    def test_deliberately_secret_like_thread_name_is_never_reported(self):
        tracker = pull.PhaseTracker(watch_sec=0.01)
        entered = threading.Event()
        release = threading.Event()

        def worker():
            with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_FSYNC, tracker=tracker):
                entered.set()
                release.wait(2)

        thread = threading.Thread(target=worker, name="Authorization: Bearer sk-live-SECRET")
        thread.start()
        try:
            self.assertTrue(entered.wait(2))
            reports = pull.stall_trace_report(tracker, threshold=0)
        finally:
            release.set()
            thread.join(2)
        self.assertEqual(len(reports), 1)
        payload = reports[0]
        self.assertNotIn("thread_name", payload)
        text = json.dumps(payload)
        self.assertNotIn("SECRET", text)
        self.assertNotIn("Authorization", text)


class CopyFastPathTraceTests(unittest.TestCase):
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
        self.patch("r2_copy_resources", return_value=pull.R2_COPY_FLOOR + 2_000_000_000)
        self.patch("storage_status", return_value={"available": True, "free_bytes": pull.R2_COPY_FLOOR + 2_000_000_000})
        self.patch("CLIENT_VERSION", pull.STALL_TRACE_CLIENT_VERSION)
        self.patch("R2_COPY_TELEMETRY", pull.R2CopyTelemetry())
        patcher = mock.patch.object(pull, "TRACE", pull.PhaseTracker(watch_sec=0))
        self.trace = patcher.start()
        # Keep every completion: the production bound is 16 per batch.
        self.trace.completed = collections.deque(maxlen=256)
        self.addCleanup(patcher.stop)

    def patch(self, name, *args, **kwargs):
        return self.resources.enter_context(mock.patch.object(pull, name, *args, **kwargs))

    def task(self):
        item = dict(kind="raw", source_id=1, stream_id=3, recording_id=2,
                    relative_path="p/clip.mp4", size_bytes=len(self.body),
                    sha256=hashlib.sha256(self.body).hexdigest(), object_key="raw/1.mp4")
        return dict(id=1, token="%048x" % 1, etag=self.etag[1:-1], item=item,
                    policy_sha256=pull.R2_RETIRE_COPY_POLICY,
                    clip=dict(item, clip_id=1, clip_start_at="2026-09-20T00:00:00Z",
                              clip_end_at="2026-09-20T00:01:00Z"),
                    url="https://r2.example/copy/1?signature=test",
                    headers={"If-Match": [self.etag]})

    def open(self, request, timeout):
        response = io.BytesIO(self.body)
        response.status = 200
        response.headers = {"ETag": self.etag, "Content-Length": str(len(self.body))}
        return response

    def local(self, task):
        return pull.r2_fast_copy_local(self.cfg, self.runtime, self.inventory, self.stop,
                                       threading.Event(), time.monotonic() + 60, task, False)

    def seen_steps(self):
        return [entry["step"] for entry in pull.stall_trace_report(self.trace, threshold=10 ** 6)]

    def test_blocked_local_resource_guard_reports_its_step(self):
        def slow_resources(*args, **kwargs):
            raise pull.R2CopyHold("copy free-space floor")

        original_check = pull.R2FastCopyGuard.check

        def fresh_check(guard):
            # The real 2 s resource cache would skip the patched read.
            guard.checked = float("-inf")
            return original_check(guard)

        task = self.task()
        with mock.patch.object(pull, "r2_copy_resources", side_effect=slow_resources), \
             mock.patch.object(pull.R2FastCopyGuard, "check", fresh_check), \
             mock.patch.object(pull.urllib.request, "build_opener",
                               return_value=SimpleNamespace(open=self.open)):
            with self.assertRaises(pull.R2CopyHold):
                self.local(task)
        self.assertEqual(self.trace.entries, {})

    def test_get_first_byte_and_publish_steps_are_recorded(self):
        task = self.task()
        with mock.patch.object(pull.urllib.request, "build_opener",
                               return_value=SimpleNamespace(open=self.open)):
            info, payload, committed = self.local(task)
        self.assertEqual(committed, len(self.body))
        steps = self.seen_steps()
        for step in ("copy_item", "copy_parent_open", "copy_file_open", "copy_get_first_byte",
                     "copy_get_transfer", "copy_publish", "copy_fsync", "copy_directory_fsync"):
            self.assertIn(step, steps)

    def test_hash_and_sidecar_steps_are_recorded(self):
        task = self.task()
        with mock.patch.object(pull.urllib.request, "build_opener",
                               return_value=SimpleNamespace(open=self.open)):
            self.local(task)
        steps = self.seen_steps()
        self.assertIn("copy_get_hash", steps)
        self.assertIn("copy_sidecar", steps)

    def test_verify_existing_path_records_the_reread_hash(self):
        task = self.task()
        with mock.patch.object(pull.urllib.request, "build_opener",
                               return_value=SimpleNamespace(open=self.open)):
            self.local(task)
        verified = dict(task, work_mode="verify_existing")
        self.local(verified)
        steps = self.seen_steps()
        self.assertIn("copy_hash", steps)

    def test_inventory_commit_phase_wraps_the_scan_batch(self):
        self.inventory._commit_scan_batch((1, 0, {}), [("INSERT INTO meta(key,value) VALUES('t','1')", ())])
        steps = self.seen_steps()
        self.assertIn("inventory_commit", steps)


class HeartbeatTraceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = support.NASPullTests().config(Path(self.tmp.name))
        self.sent = []
        patcher = mock.patch.object(pull, "TRACE", pull.PhaseTracker(watch_sec=0))
        self.trace = patcher.start()
        self.addCleanup(patcher.stop)

    def transport(self, url, method, headers, **kwargs):
        self.sent.append(json.loads(kwargs["body"]))
        return 200, {}, b'{"ok":true}'

    def test_storage_and_transport_phases_are_traced(self):
        runtime = pull.Runtime(self.cfg)
        with mock.patch.object(pull, "storage_status", return_value={"available": True, "free_bytes": 9000}), \
             mock.patch.object(pull, "r2_copy_http", side_effect=self.transport):
            self.assertEqual(pull.send_heartbeat(self.cfg, runtime, None), {"ok": True})
        steps = [entry["step"] for entry in pull.stall_trace_report(self.trace, threshold=10 ** 6)]
        self.assertIn("heartbeat_payload", steps)
        self.assertIn("heartbeat_storage", steps)
        self.assertIn("heartbeat_transport", steps)
        self.assertIn("heartbeat_response", steps)
        self.assertEqual(self.sent[0]["storage"]["free_bytes"], 9000)

    def test_payload_inventory_and_copy_status_phases(self):
        inventory = pull.Inventory(self.cfg)
        self.addCleanup(inventory.close)
        runtime = pull.Runtime(self.cfg, inventory)
        runtime.heartbeat_payload(None)
        steps = [entry["step"] for entry in pull.stall_trace_report(self.trace, threshold=10 ** 6)]
        self.assertIn("heartbeat_inventory", steps)
        self.assertIn("heartbeat_quarantine", steps)
        self.assertIn("heartbeat_copy_status", steps)

    def test_held_inventory_does_not_block_upload_or_fake_heartbeat_authority(self):
        version = mock.patch.object(pull, "CLIENT_VERSION", pull.STALL_TRACE_CLIENT_VERSION)
        version.start()
        self.addCleanup(version.stop)
        inventory = pull.Inventory(self.cfg)
        self.addCleanup(inventory.close)
        runtime = pull.Runtime(self.cfg, inventory)
        runtime.host_facts = lambda: {"machine": "fixture"}
        runtime.storage_challenge.receive("a" * 64)
        ring = pull.ClientLogRing()
        uploaded, errors, sequences = threading.Event(), [], []
        bodies = []

        def upload(cfg, method, path, body, timeout):
            self.assertEqual((method, path), ("POST", "/account/connections/client-logs"))
            bodies.append(body)
            uploaded.set()
            return {"ok": True}

        def run(fn):
            try:
                fn()
            except Exception as exc:
                errors.append(exc)

        heartbeat = threading.Thread(target=run, args=(
            lambda: pull.send_heartbeat(self.cfg, runtime, None),))
        logger = threading.Thread(target=run, args=(
            lambda: sequences.append(pull.client_log_upload_once(self.cfg, runtime, inventory, 0)),))
        storage = {"available": True, "total_bytes": 10000, "free_bytes": 9000}
        with mock.patch.object(pull, "CLIENT_LOG_RING", ring), \
             mock.patch.object(pull, "request_json", side_effect=upload), \
             mock.patch.object(pull, "storage_status", return_value=storage), \
             mock.patch.object(pull, "r2_copy_http", side_effect=self.transport):
            inventory.lock.acquire()
            try:
                heartbeat.start()
                deadline = time.monotonic() + 5
                entry = None
                while time.monotonic() < deadline and entry is None:
                    for phase in pull.stall_trace_report(self.trace, threshold=0):
                        if (phase["event"] == "stuck_phase" and phase["step"] == "inventory_lock_wait"
                                and {"lane": "heartbeat", "step": "heartbeat_inventory"} in phase["parent_phases"]):
                            entry = phase
                            break
                    if entry is None:
                        time.sleep(.01)
                self.assertIsNotNone(entry, "heartbeat did not wait on the actual inventory lock")
                ring.record("WARN", "stall watchdog " + json.dumps(entry))
                logger.start()
                self.assertTrue(uploaded.wait(5), "typed log upload waited for the held lock")
                self.assertEqual(self.sent, [], "uncertain heartbeat must not send a budget-bearing sample")
                self.assertNotIn("journal_entries", bodies[0])
                self.assertNotIn("quarantined", bodies[0])
                self.assertEqual(payloads([line["message"] for line in bodies[0]["lines"]])[0]["step"],
                                 "inventory_lock_wait")
            finally:
                inventory.lock.release()
                heartbeat.join(5)
                if logger.ident is not None:
                    logger.join(5)
        self.assertFalse(heartbeat.is_alive() or logger.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(sequences, [bodies[0]["lines"][-1]["seq"]])
        # Once the real inventory authority is available, ordinary heartbeat
        # semantics and fresh mounted-storage sampling are unchanged.
        self.assertEqual(self.sent[0]["client_version"], pull.STALL_TRACE_CLIENT_VERSION)
        self.assertEqual(self.sent[0]["cleanup"]["r2_copy"]["mismatch_latched"], 0)
        self.assertEqual(self.sent[0]["storage"], dict(storage, challenge_nonce="a" * 64))

    def test_log_upload_unreadable_counts_are_omitted_and_next_upload_recovers(self):
        inventory = pull.Inventory(self.cfg)
        self.addCleanup(inventory.close)
        runtime = pull.Runtime(self.cfg, inventory)
        ring = pull.ClientLogRing()
        bodies = []
        with mock.patch.object(pull, "CLIENT_LOG_RING", ring), \
             mock.patch.object(pull, "request_json", side_effect=lambda *a, **k: bodies.append(k["body"]) or {}):
            ring.record("WARN", "first")
            with mock.patch.object(pull, "cleanup_journal", side_effect=OSError("fixture")):
                seq = pull.client_log_upload_once(self.cfg, runtime, inventory, 0)
            ring.record("WARN", "second")
            seq = pull.client_log_upload_once(self.cfg, runtime, inventory, seq)
            pull.client_log_upload_once(self.cfg, runtime, None, seq)
        self.assertNotIn("journal_entries", bodies[0])
        self.assertNotIn("quarantined", bodies[0])
        self.assertEqual((bodies[1]["journal_entries"], bodies[1]["quarantined"]), (0, 0))
        self.assertEqual([line["message"] for line in bodies[1]["lines"]], ["second"])
        self.assertNotIn("journal_entries", bodies[2])
        self.assertNotIn("quarantined", bodies[2])


class VersionCompatibilityTests(unittest.TestCase):
    def test_stall_trace_is_serve_check_plus_tracing(self):
        self.assertEqual(pull.STALL_TRACE_CLIENT_VERSION, "r2-copy-v8-stall-trace")
        self.assertEqual(pull.CLIENT_VERSION, "development")
        for versions in (pull.SERVE_CHECK_ACCOUNTED_VERSIONS, pull.DAY_ACCOUNTED_VERSIONS,
                         pull.DAY_RECEIPT_RECOVERY_VERSIONS, pull.NAS_SERVED_COPY_VERSIONS,
                         pull.NAS_SWAP_DAY_VERSIONS, pull.NAS_LIVE_WINDOW_DAY_VERSIONS,
                         pull.FAST_COPY_VERSIONS, pull.NAS_DELIVERY_COPY_VERSIONS,
                         pull.LOW_MEMORY_CLEANUP_VERSIONS):
            self.assertIn(pull.SERVE_CHECK_CLIENT_VERSION, versions)
            self.assertIn(pull.STALL_TRACE_CLIENT_VERSION, versions)
        self.assertEqual(pull.SERVE_CHECK_ACCOUNTED_VERSIONS,
                         frozenset((pull.SERVE_CHECK_CLIENT_VERSION, pull.STALL_TRACE_CLIENT_VERSION,
                                    pull.DIRTY_INDEX_CLIENT_VERSION)))

    def test_partial_recovery_prefix_accepts_both_exact_labels(self):
        item = dict(kind="served", relative_path="joined/b/file.mp4", source_id=7, size_bytes=10,
                    sha256="a" * 64, object_key="joined/b/objects/" + "a" * 64 + ".mp4")
        task = dict(id=9, item=item, policy_sha256=pull.R2_RETIRE_COPY_POLICY)
        expected = ".file.mp4.r2-copy-7-recovery-9-"
        for version in (pull.SERVE_CHECK_CLIENT_VERSION, pull.STALL_TRACE_CLIENT_VERSION):
            with mock.patch.object(pull, "CLIENT_VERSION", version):
                self.assertEqual(pull.r2_fast_copy_recovery_prefix(item, task), expected)
        with mock.patch.object(pull, "CLIENT_VERSION", pull.DAY_ACCOUNTED_CLIENT_VERSION):
            with self.assertRaises(pull.R2CopyBlocked):
                pull.r2_fast_copy_recovery_prefix(item, task)


class DiagnosticSafetyTests(unittest.TestCase):
    def test_tracker_errors_never_escape(self):
        broken = SimpleNamespace(begin=mock.Mock(side_effect=RuntimeError("boom")),
                                 end=mock.Mock(side_effect=RuntimeError("boom")))
        with mock.patch.object(pull, "TRACE", broken):
            with pull.phase_scope(pull.TraceLane.COPY, pull.TraceStep.COPY_FSYNC):
                pass

    def test_frames_are_restricted_to_this_source(self):
        frames = pull.stall_trace_frames(threading.get_ident())
        self.assertTrue(all(set(frame) == {"function", "line"} for frame in frames))
        self.assertLessEqual(len(frames), pull.STALL_PHASE_FRAMES_MAX)

    def test_report_line_stays_under_the_log_bound(self):
        tracker = pull.PhaseTracker(watch_sec=0.01)
        mark = pull.phase_begin(pull.TraceLane.COPY, pull.TraceStep.COPY_SIDECAR, tracker=tracker)
        try:
            reports = pull.stall_trace_report(tracker, threshold=0)
        finally:
            pull.phase_end(mark, tracker=tracker)
        self.assertEqual(len(reports), 1)
        line = "stall watchdog " + json.dumps(reports[0], sort_keys=True, separators=(",", ":"))
        self.assertLess(len(line), pull.CLIENT_LOG_LINE_MAX)


if __name__ == "__main__":
    unittest.main()
