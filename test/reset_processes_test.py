"""Linux-only integration and scoping checks for the reset signal helper."""
import importlib.util
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

HELPER = pathlib.Path(__file__).resolve().parents[1] / 'reset-processes.py'
spec = importlib.util.spec_from_file_location('reset_processes', HELPER)
r = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = r
spec.loader.exec_module(r)


class ResetProcessTests(unittest.TestCase):
    def test_scope(self):
        root = '/home/me/project'
        script = '/home/me/bin/shard'
        def proc(cwd, *args, uid=os.getuid()):
            return r.Proc(123, 1, 42, cwd, args, uid)
        self.assertTrue(r.scoped(proc(root, 'bb', script, 'run'), root, script))
        self.assertFalse(r.scoped(proc(root+'-other', 'bb', script, 'run'), root, script))
        self.assertFalse(r.scoped(proc(root, 'bb', '/another/shard', 'run'), root, script))
        self.assertFalse(r.scoped(proc(root, 'bb', script, 'report'), root, script))
        self.assertFalse(r.scoped(proc(root, 'bb', script, 'run', uid=os.getuid()+1), root, script))
        run = root+'/.ygg/runs/run-abc'
        worker = root+'/.ygg/workers/2'
        self.assertTrue(r.scoped(proc(worker, 'bb', script, 'worker', run, worker, 'jvm'), root, script))
        self.assertFalse(r.scoped(proc(worker, 'bb', script, 'worker', run+'-x/other', worker, 'jvm'), root, script))
        args = ('setsid', '--wait', '--', 'bwrap', '--die-with-parent', '--unshare-pid', '--bind', worker, worker, '--chdir', worker, '--', 'java')
        self.assertTrue(r.scoped(proc(worker, *args), root, script))
        self.assertFalse(r.scoped(proc(worker, *args), root+'-other', script))
        self.assertFalse(r.scoped(proc(worker, 'bash', worker), root, script))

    @unittest.skipUnless(hasattr(os, 'pidfd_open'), 'Linux pidfds required')
    def test_stop_real_process_and_descendant_without_touching_other_repo(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = pathlib.Path(tmp)
            root, other = base/'root', base/'root-other'
            root.mkdir(); other.mkdir()
            bb, shard = base/'bb', base/'shard'
            bb.symlink_to(sys.executable)
            shard.write_text('import subprocess, sys, time\n'
                             'p = subprocess.Popen([sys.executable,"-c","import time; time.sleep(90)"])\n'
                             'print(p.pid, flush=True)\n'
                             'time.sleep(90)\n')
            processes = []
            try:
                for cwd in (root, other):
                    p = subprocess.Popen([str(bb), str(shard), 'run'], cwd=cwd,
                                         stdout=subprocess.PIPE, text=True)
                    processes.append((p, int(p.stdout.readline())))
                subprocess.run([sys.executable, str(HELPER), str(root), str(shard)], check=True, timeout=30)
                self.assertIsNotNone(processes[0][0].poll())
                self.assertIsNone(r.read_proc(processes[0][1]))
                self.assertIsNone(processes[1][0].poll())
                self.assertIsNotNone(r.read_proc(processes[1][1]))
            finally:
                for p, child in processes:
                    try:
                        os.kill(child, 15)
                    except ProcessLookupError:
                        pass
                    if p.poll() is None:
                        p.terminate()
                    p.wait(timeout=5)
                    p.stdout.close()

    @unittest.skipUnless(hasattr(os, 'pidfd_open'), 'Linux pidfds required')
    def test_graceful_supervisor_shutdown_precedes_descendant_signals(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            bb, shard = root/'bb', root/'shard'
            bb.symlink_to(sys.executable)
            shard.write_text(
                'import subprocess, signal, sys, time\n'
                'p = subprocess.Popen([sys.executable,"-c","import time; time.sleep(90)"])\n'
                'def shutdown(*args):\n'
                '    time.sleep(.5)\n'
                '    print("child alive" if p.poll() is None else "child killed early", flush=True)\n'
                '    if p.poll() is None: p.terminate()\n'
                '    p.wait(timeout=5)\n'
                '    sys.exit(0)\n'
                'signal.signal(signal.SIGTERM, shutdown)\n'
                'print("ready", flush=True)\n'
                'time.sleep(90)\n')
            proc = subprocess.Popen([str(bb), str(shard), 'run'], cwd=root,
                                    stdout=subprocess.PIPE, text=True)
            try:
                self.assertEqual('ready', proc.stdout.readline().strip())
                subprocess.run([sys.executable, str(HELPER), str(root), str(shard)],
                               check=True, timeout=70)
                self.assertEqual('child alive', proc.stdout.readline().strip())
                self.assertEqual(0, proc.wait(timeout=5))
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
                proc.stdout.close()

    @unittest.skipUnless(hasattr(os, 'pidfd_open'), 'Linux pidfds required')
    def test_unknown_clone_user_refuses_reset_without_signalling(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            clone = root/'.ygg'/'workers'/'1'
            clone.mkdir(parents=True)
            proc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(90)'], cwd=clone)
            try:
                result = subprocess.run([sys.executable, str(HELPER), str(root), str(root/'shard')],
                                        capture_output=True, text=True, timeout=10)
                self.assertNotEqual(0, result.returncode)
                self.assertIn('unverified processes using worker clones', result.stderr)
                self.assertIsNone(proc.poll())
            finally:
                proc.terminate()
                proc.wait(timeout=5)


if __name__ == '__main__':
    unittest.main()
