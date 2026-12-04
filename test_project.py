import unittest, tempfile, pathlib, json
from project import demo
class WorkflowTests(unittest.TestCase):
    def test_end_to_end(self):
        with tempfile.TemporaryDirectory() as d:
            result=demo(pathlib.Path(d))
            self.assertIsInstance(result,dict); self.assertTrue(result); json.dumps(result)
    def test_repeat_fresh_state(self):
        with tempfile.TemporaryDirectory() as a, tempfile.TemporaryDirectory() as b:
            self.assertEqual(demo(pathlib.Path(a)),demo(pathlib.Path(b)))
if __name__=='__main__': unittest.main()
