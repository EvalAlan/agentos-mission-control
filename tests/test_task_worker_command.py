import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("agentos_task_worker", ROOT / "scripts" / "agentos_task_worker.py")
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


class HermesCommandTest(unittest.TestCase):
    def test_prompt_is_referenced_by_path_not_stdin_marker(self):
        cmd = worker.hermes_command(Path("/tmp/x/task-1.md"))
        self.assertEqual(cmd[:3], ["hermes", "chat", "-q"])
        self.assertNotIn("@-", cmd)
        self.assertIn("/tmp/x/task-1.md", cmd[3])
        self.assertLess(len(cmd[3]), 400)


if __name__ == "__main__":
    unittest.main()
