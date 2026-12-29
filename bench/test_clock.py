#!/usr/bin/env python3
"""Native clock smoke on Linux. The serving binary has its own gate in live.py."""

import ctypes
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "kill"))
import node


def sample():
    libc = ctypes.CDLL(None)
    tv = (ctypes.c_long * 2)()
    if libc.gettimeofday(tv, None):
        raise RuntimeError("gettimeofday")
    libc.time.restype = ctypes.c_long
    print(json.dumps([time.clock_gettime(time.CLOCK_REALTIME), tv[0] + tv[1] / 1e6,
                      libc.time(None), time.monotonic(), time.clock_gettime(time.CLOCK_BOOTTIME)]))


class Clock(unittest.TestCase):
    def setUp(self):
        root = HERE.parent / "target"
        root.mkdir(exist_ok=True)
        folder = tempfile.TemporaryDirectory(dir=root)
        self.addCleanup(folder.cleanup)
        self.out = pathlib.Path(folder.name)

    def test_wall_only(self):
        lib, offset = self.out / "clock.so", self.out / "offset"
        env = dict(os.environ, TMPDIR=str(self.out))
        subprocess.run(["cc", "-shared", "-fPIC", "-Wall", "-Wextra", "-Werror", "-O2",
                        HERE / "kill/clock.c", "-o", lib], env=env, check=True)
        for ms in (3600000, -3600000, -3050, 3950, 0):
            offset.write_text(str(ms))
            clocks = (time.time, time.time, time.time, time.monotonic, lambda: time.clock_gettime(time.CLOCK_BOOTTIME))
            before = [clock() for clock in clocks]
            output = subprocess.check_output([sys.executable, "-IB", __file__, "sample"],
                                             env=dict(env, LD_PRELOAD=str(lib), KILL_CLOCK_FILE=str(offset)))
            for i, value in enumerate(json.loads(output)):
                actual = value - (ms / 1000 if i < 3 else 0)
                self.assertGreaterEqual(actual, before[i] - (1 if i == 2 else 0))
                self.assertLessEqual(actual, clocks[i]())

    def test_loader_ignored_missing_library(self):
        runner = node.Node([sys.executable, "-IB", "-c", "import time; time.sleep(10)"],
                           str(self.out / "log"), str(self.out / "events"), clock=str(self.out / "absent.so"))
        self.assertEqual(runner.start()[0], 200)
        try:
            self.assertEqual(runner.change_clock(3000), (500, "clock library not mapped by child"))
        finally:
            runner.signal(signal.SIGTERM, "stop")


if __name__ == "__main__":
    if sys.argv[1:] == ["sample"]:
        sample()
    else:
        unittest.main()
