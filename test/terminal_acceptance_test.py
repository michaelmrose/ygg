#!/usr/bin/env python3
"""Native PTY acceptance of the Shard broker's production console reader.

No clone, sandbox or production cancellation is invoked. Explicitly
running this test requires Babashka; absence is a failure, not a skip.
"""
import errno
import os
from pathlib import Path
import pty
import select
import shutil
import subprocess
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
BB = os.environ.get("SHARD_TEST_BB", "bb")


class Terminal:
    """Directly owned child and PTY; bounded reads, no numeric group signals."""
    def __init__(self, argv):
        self.master, slave = pty.openpty()
        try:
            self.process = subprocess.Popen(
                argv, cwd=ROOT, stdin=slave, stdout=slave, stderr=slave,
                start_new_session=True,
            )
        except BaseException:
            os.close(self.master)
            raise
        finally:
            os.close(slave)
        self.output = bytearray()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            if self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=3)
        finally:
            os.close(self.master)

    def read(self, timeout):
        ready, _, _ = select.select([self.master], [], [], max(0, timeout))
        if not ready:
            return False
        try:
            data = os.read(self.master, 65536)
        except OSError as exc:
            if exc.errno != errno.EIO:  # Linux PTY slave closed.
                raise
            data = b""
        self.output.extend(data)
        return bool(data)

    def expect(self, marker, timeout=20):
        target = marker.encode()
        deadline = time.monotonic() + timeout
        while target not in self.output:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f"Missing {marker!r}: {self.output!r}")
            if not self.read(min(remaining, 0.2)) and self.process.poll() is not None:
                raise AssertionError(f"Child exited before {marker!r}: {self.output!r}")

    def send(self, data):
        os.write(self.master, data)

    def finish(self):
        deadline = time.monotonic() + 5
        while self.process.poll() is None and time.monotonic() < deadline:
            self.read(0.1)
        if self.process.poll() is None:
            raise AssertionError(f"Child failed to exit: {self.output!r}")
        while self.read(0):
            pass
        if self.process.returncode != 0:
            raise AssertionError(f"Exit {self.process.returncode}: {self.output!r}")


def command(mode):
    return [BB, "--classpath", "src", "test/terminal_probe.clj", mode]


class TerminalAcceptance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which(BB):
            raise RuntimeError(f"Required Babashka executable unavailable: {BB}")

    def test_accept_decline_and_eof(self):
        for answer, expected in [(b"y\n", "PROBE INTENT 1 a"),
                                 (b"\n", "PROBE DECLINED"),
                                 (b"\x04", "PROBE INPUT CLOSED")]:
            with self.subTest(answer=answer), Terminal(command("reply")) as terminal:
                terminal.expect("PROBE CONSOLE true")
                terminal.expect("Abort this job? [y/N]")
                terminal.send(answer)
                terminal.expect(expected)
                terminal.finish()

    def test_unanswered_prompt_does_not_prevent_exit(self):
        with Terminal(command("no-answer")) as terminal:
            terminal.expect("Abort this job? [y/N]")
            terminal.expect("PROBE CONTINUED WITHOUT ANSWER")
            terminal.finish()
            self.assertNotIn(b"PROBE INTENT", terminal.output)

    def test_expired_prompt_can_print_while_input_waits(self):
        with Terminal(command("stale")) as terminal:
            terminal.expect("Abort this job? [y/N]")
            terminal.expect("expired; any late answer is ignored")
            terminal.send(b"y\n")
            terminal.expect("PROBE STALE DISCARDED")
            terminal.finish()
            self.assertNotIn(b"PROBE INTENT", terminal.output)

    def test_piped_yes_is_not_operator_consent(self):
        result = subprocess.run(command("reply"), cwd=ROOT, input=b"y\n",
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                timeout=20, check=True)
        self.assertIn(b"PROBE CONSOLE false", result.stdout)
        self.assertIn(b"PROBE UNATTENDED", result.stdout)
        self.assertNotIn(b"Abort this job?", result.stdout)
        self.assertNotIn(b"PROBE INTENT", result.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
