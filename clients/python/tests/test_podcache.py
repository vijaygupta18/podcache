"""Run with PODCACHE_DAEMON pointing at a built podcached."""

import multiprocessing
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from podcache import ConfigMismatch, PodCache, ServerError, Unavailable  # noqa: E402


def stampede_worker(path, barrier, loads, results):
    with PodCache.open("16mb", socket_path=path, op_timeout=2) as cache:
        barrier.wait()

        def load():
            with loads.get_lock():
                loads.value += 1
            time.sleep(0.2)
            return {"v": 1}

        results.put(cache.get_or_load("k", load, ttl=60))


class PodCacheTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="pc")
        self.path = os.path.join(self.dir, "c.sock")
        self.cache = self.open()

    def tearDown(self):
        try:
            os.kill(self.cache.stats()["pid"], signal.SIGTERM)
        except Unavailable:
            pass
        self.cache.close()
        # The daemon removes its socket as it stops, so do not race with it.
        deadline = time.monotonic() + 5
        while os.path.exists(self.path) and time.monotonic() < deadline:
            time.sleep(0.01)
        shutil.rmtree(self.dir)

    def open(self, **kw):
        kw.setdefault("op_timeout", 2)
        kw.setdefault("max_memory", "16mb")
        return PodCache.open(socket_path=self.path, **kw)

    def test_basics(self):
        c = self.cache
        self.assertEqual(c.get("k", "none"), "none")
        self.assertTrue(c.set("k", {"name": "आशा"}, ttl=60))
        self.assertEqual(c.get("k"), {"name": "आशा"})
        self.assertTrue(0 < c.ttl("k") <= 60)
        self.assertTrue(c.set("k2", None))
        self.assertIsNone(c.ttl("k2"))
        self.assertEqual(c.get_many(["k2", "nope"]), {"k2": None})
        self.assertEqual(c.get_or_load("k2", lambda: self.fail("None was not cached")), None)
        c.delete("k", "k2")
        self.assertIsNone(c.get("k"))
        with self.assertRaises(KeyError):
            c.ttl("k")
        self.assertEqual([c.incr("n"), c.incr("n", 5)], [1, 6])
        self.assertTrue(c.expire("n", 0.02))
        time.sleep(0.05)
        self.assertIsNone(c.get("n"))
        self.assertFalse(c.set("big", "x" * (2 << 20)))
        self.assertFalse(c.set("huge", "x" * (10 << 20)))
        with self.assertRaises(ValueError):
            c.set("k", 1, ttl=0)
        c.set("text", "abc")
        with self.assertRaises(ServerError):
            c.incr("text")

    def test_config_mismatch(self):
        with self.assertRaises(ConfigMismatch):
            self.open(eviction="lru")

    def test_missing_daemon(self):
        with self.assertRaises(Unavailable):
            PodCache.open("16mb", socket_path=self.path + "2", daemon_path="/does/not/exist")

    def test_stampede_across_processes(self):
        mp = multiprocessing.get_context("spawn")
        loads, barrier, results = mp.Value("i", 0), mp.Barrier(8), mp.Queue()
        args = (self.path, barrier, loads, results)
        workers = [mp.Process(target=stampede_worker, args=args) for _ in range(8)]
        for w in workers:
            w.start()
        self.assertEqual([results.get(timeout=20) for _ in workers], [{"v": 1}] * 8)
        for w in workers:
            w.join()
        self.assertEqual(loads.value, 1)

    def test_load_error_passes_on(self):
        with self.assertRaises(ZeroDivisionError):
            self.cache.get_or_load("k", lambda: 1 // 0)
        start = time.monotonic()
        self.assertEqual(self.cache.get_or_load("k", lambda: 7), 7)
        self.assertLess(time.monotonic() - start, 1)

    def test_delete_during_load(self):
        def load():
            self.cache.delete("k")
            return "old"

        self.assertEqual(self.cache.get_or_load("k", load), "old")
        self.assertIsNone(self.cache.get("k"))

    def test_daemon_crash(self):
        old = self.cache.stats()["pid"]
        os.kill(old, signal.SIGKILL)
        for _ in range(20):
            self.assertEqual(self.cache.get_or_load("k", lambda: "loaded"), "loaded")
        self.cache.delete("k")
        new = self.cache.stats()["pid"]
        self.assertNotEqual(new, old)
        os.kill(new, signal.SIGKILL)
        self.cache.delete("k")  # must bring it back

    def test_daemon_does_not_hold_the_output_open(self):
        path = self.path + "2"
        code = (
            "import sys; sys.path.insert(0, sys.argv[1]); from podcache import PodCache;"
            "print(PodCache.open('16mb', socket_path=sys.argv[2]).stats()['pid'])"
        )
        package = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
        done = subprocess.run(
            [sys.executable, "-c", code, package, path],
            capture_output=True, text=True, timeout=20, check=True,
        )
        os.kill(int(done.stdout), signal.SIGTERM)
        self.assertEqual(done.stderr, "")
        with open(path + ".log") as f:
            self.assertIn("serving", f.read())

    def test_fork_while_in_use(self):
        """Parent and child must never read each other's replies."""
        for i in range(50):
            self.cache.set(f"k{i}", i)
        stop = threading.Event()
        errors = []

        def hammer():
            while not stop.is_set():
                for i in range(50):
                    if self.cache.get(f"k{i}") != i:
                        errors.append(i)

        threads = [threading.Thread(target=hammer) for _ in range(4)]
        for t in threads:
            t.start()
        children = []
        for _ in range(5):
            pid = os.fork()
            if pid == 0:
                ok = all(self.cache.get(f"k{i}") == i for _ in range(20) for i in range(50))
                os._exit(0 if ok else 1)
            children.append(pid)
        codes = [os.waitpid(p, 0)[1] for p in children]
        stop.set()
        for t in threads:
            t.join()
        self.assertEqual(codes, [0] * 5)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
