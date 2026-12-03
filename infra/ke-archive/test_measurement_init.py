"""Offline regression: the actual frozen classifier must import serially per process."""
import importlib.util
from pathlib import Path
import sys
import threading
import types
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pins


class MeasurementInitializationTests(unittest.TestCase):
    def setUp(self):
        self.assertEqual(pins.mismatches(), [])
        # Load the real pinned runner. Avoid a live source or historical shim
        # directory: the measured shim's shared prepare/import is the seam.
        spec = importlib.util.spec_from_file_location('test_measurement_runner', pins.V85R / 'runner.py')
        self.runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.runner)
        self.shim = types.ModuleType('shim')
        self.shim.runner = self.runner
        self.shim.prepare = Mock()
        self.r2u = types.ModuleType('r2u')
        self.r2u.head = Mock(side_effect=AssertionError('unexpected source read'))
        spec = importlib.util.spec_from_file_location('measurement_v2', Path(__file__).parent / 'measurement/v2/runcls.py')
        self.harness = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, shim=self.shim, r2u=self.r2u), patch.object(sys, 'path', list(sys.path)):
            spec.loader.exec_module(self.harness)

    def test_real_classifier_imports_cannot_overlap(self):
        # With the old code B enters while A's global Path remap is active.
        # A then restores Path before B imports classifier79, failing exactly
        # as Sunny did. With the lock B must wait until A has fully restored.
        original_spec = importlib.util.spec_from_file_location
        original_init, original_new = Path.__init__, Path.__new__
        a_import, b_attempt, b_prepare, b_import, a_done = (threading.Event() for _ in range(5))
        results, errors, overlap = {}, {}, []

        def prepare():
            if threading.current_thread().name == 'B':
                b_prepare.set()
        self.shim.prepare.side_effect = prepare

        def instrument_spec(name, *args, **kwargs):
            spec = original_spec(name, *args, **kwargs)
            if name == 'v85r_classifier':
                real = spec.loader.exec_module

                def execute(module):
                    if threading.current_thread().name == 'A':
                        a_import.set()
                        if not b_attempt.wait(3):
                            raise AssertionError('B never attempted initialization')
                        overlap.append(b_import.wait(.25))
                        overlap.append(b_prepare.is_set())
                    else:
                        b_import.set()
                        if not a_done.wait(3):
                            raise AssertionError('A never restored Path')
                    real(module)

                spec.loader.exec_module = execute
            return spec

        def initialize():
            name = threading.current_thread().name
            if name == 'B':
                b_attempt.set()
            try:
                m = self.harness.cls()
                results[name] = (m, self.harness.cls() is m)
            except BaseException as exc:
                errors[name] = f'{type(exc).__name__}: {exc}'
            finally:
                if name == 'A':
                    a_done.set()

        with patch('importlib.util.spec_from_file_location', instrument_spec):
            a = threading.Thread(target=initialize, name='A')
            b = threading.Thread(target=initialize, name='B')
            try:
                a.start()
                self.assertTrue(a_import.wait(3))
                b.start()
                a.join(5)
                b.join(5)
                self.assertFalse(a.is_alive() or b.is_alive(), 'initialization deadlock')
                self.assertFalse(errors, errors)
                self.assertEqual(overlap, [False, False])
                self.assertEqual(set(results), {'A', 'B'})
                self.assertTrue(all(cached for _, cached in results.values()))
                self.assertIsNot(results['A'][0], results['B'][0])
                self.assertIs(Path.__init__, original_init)
                self.assertIs(Path.__new__, original_new)
            finally:
                # The old implementation could leak a wrapper after failure.
                Path.__init__, Path.__new__ = original_init, staticmethod(original_new)

    def test_setup_or_import_failure_is_not_a_scored_seam(self):
        for owner, method in ((self.shim, 'prepare'), (self.runner, 'classifier')):
            with self.subTest(method=method):
                self.harness._tl = threading.local()
                with patch.object(owner, method, side_effect=FileNotFoundError('setup fault')):
                    with self.assertRaisesRegex(FileNotFoundError, 'setup fault'):
                        self.harness.run_job({'prev_key': 'never', 'next_key': 'never'})
                self.r2u.head.assert_not_called()


if __name__ == '__main__':
    unittest.main()
