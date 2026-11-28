from pathlib import Path
import runpy
import unittest
from unittest.mock import patch


class RetirementHoldTests(unittest.TestCase):
    def test_wrapper_refuses_before_starting_a_previous_executable(self):
        script = Path(__file__).with_name("apply.py")
        with patch("sys.argv", [str(script), "--stoaramactl", "/old-stoaramactl"]), patch("os.execv") as execute:
            with self.assertRaisesRegex(SystemExit, "apply is held"):
                runpy.run_path(str(script), run_name="__main__")
        execute.assert_not_called()

if __name__ == "__main__":
    unittest.main()
