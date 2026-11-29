#!/usr/bin/env python3
"""Stop only the installed Shard's processes for one repository.

Linux pidfds avoid signaling a reused numeric PID. No process group is killed
based solely on a historical receipt. A live foreign lock or busy mount is
left to Ygg's independent verification; this helper never changes ZFS.
"""
import os
import pathlib
import re
import select
import signal
import sys
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class Proc:
    pid: int
    parent: int
    start: int
    cwd: str
    argv: tuple
    uid: int


def read_proc(pid):
    path = pathlib.Path('/proc') / str(pid)
    try:
        fields = (path / 'stat').read_text().rsplit(')', 1)[1].split()
        if fields[0] in ('Z', 'X'):
            return None
        uid = path.stat().st_uid
        try:
            cwd = os.readlink(path / 'cwd')
        except PermissionError:
            cwd = ''
        try:
            argv = tuple(os.fsdecode(s) for s in (path / 'cmdline').read_bytes().split(b'\0') if s)
        except PermissionError:
            argv = ()
        return Proc(pid, int(fields[1]), int(fields[19]), cwd, argv, uid)
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None


def scan():
    return {p.pid: p for entry in pathlib.Path('/proc').iterdir()
            if entry.name.isdecimal() and (p := read_proc(int(entry.name))) is not None}


def worker_path(root, path):
    return bool(re.fullmatch(re.escape(root + '/.ygg/workers/') + r'[1-9][0-9]*', path))


def shard_args(proc, script):
    args = proc.argv
    if not args:
        return ()
    # The kernel expands the #!/usr/bin/env bb shebang to bb SCRIPT ... .
    i = 1 if os.path.basename(args[0]) in ('bb', 'babashka') else 0
    if len(args) <= i:
        return ()
    path = args[i]
    if not os.path.isabs(path):
        if not proc.cwd:
            return ()
        path = os.path.join(proc.cwd, path)
    return args[i+1:] if os.path.realpath(path) == script else ()


def scoped(proc, root, script):
    if proc.uid != os.getuid():
        return False
    args = shard_args(proc, script)
    if args and args[0] == 'run' and proc.cwd == root:
        return True
    if (len(args) >= 3 and args[0] == 'worker'
            and re.fullmatch(re.escape(root + '/.ygg/runs/') + r'run-[A-Za-z0-9][A-Za-z0-9_-]*', args[1])
            and worker_path(root, args[2])):
        return True
    # An orphaned sandbox may outlive a coordinator/worker. Match the actual
    # Shard isolation shape, not arbitrary programs mentioning the repository.
    argv = proc.argv
    if not argv:
        return False
    i = 0
    if os.path.basename(argv[0]) == 'setsid':
        if argv[1:3] != ('--wait', '--'):
            return False
        i = 3
    if len(argv) <= i or os.path.basename(argv[i]) != 'bwrap':
        return False
    try:
        end = argv.index('--', i + 1)
        opts = argv[i+1:end]
        chdir = opts[opts.index('--chdir') + 1]
    except (ValueError, IndexError):
        return False
    return (worker_path(root, chdir) and '--die-with-parent' in opts
            and '--unshare-pid' in opts
            and any(opts[j:j+3] == ('--bind', chdir, chdir) for j in range(len(opts)-2)))


def supervisor(proc, root, script):
    args = shard_args(proc, script)
    return bool(args and args[0] in ('run', 'worker')
                and scoped(proc, root, script))


def in_worker_tree(root, cwd):
    return bool(re.match(re.escape(root + '/.ygg/workers/') +
                         r'[1-9][0-9]*(?:/|$| \(deleted\)$)', cwd))


def stop(root, script):
    if not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'):
        raise RuntimeError('reset requires Linux pidfds (Python 3.9+ and Linux 5.3+)')
    # Check the kernel capability even on an idle workspace.
    os.close(os.pidfd_open(os.getpid()))
    tracked = {}  # (pid,start) -> (pidfd, Proc, safe-to-signal)
    signalled = {}  # actual TERM delivery time for each identity
    supervisors = set()
    protected = {'sudo', 'zfs', 'ygg'}
    me = os.getpid()
    try:
        start = time.monotonic()
        quiet_since = None
        while time.monotonic() - start < 60:
            procs = scan()
            # Do not target reset itself or any of its ancestors.
            ancestors = {me}
            cursor = me
            while cursor in procs and procs[cursor].parent not in ancestors:
                cursor = procs[cursor].parent
                ancestors.add(cursor)
            selected = {p.pid for p in procs.values() if p.pid not in ancestors
                        and scoped(p, root, script)}
            # Track children before signalling parents, even if later reparented.
            selected.update(p.pid for p in procs.values() if (p.pid, p.start) in tracked)
            while True:
                children = {p.pid for p in procs.values() if p.parent in selected and p.pid not in ancestors}
                if children <= selected:
                    break
                selected.update(children)
            # A Ygg command or its descendants may be completing an already
            # started ZFS transaction. Wait rather than interrupt it.
            protected_pids = {p.pid for p in procs.values() if p.pid in selected
                              and ({os.path.basename(x) for x in p.argv[:3]} & protected)}
            while True:
                more = {p.pid for p in procs.values() if p.parent in protected_pids}
                if more <= protected_pids:
                    break
                protected_pids.update(more)
            for pid in selected:
                p = procs[pid]
                if supervisor(p, root, script):
                    supervisors.add((pid, p.start))
            for pid in selected:
                p = procs[pid]
                key = (pid, p.start)
                if key in tracked:
                    continue
                try:
                    fd = os.pidfd_open(pid)
                except ProcessLookupError:
                    continue
                current = read_proc(pid)
                if current is None or current.start != p.start:
                    os.close(fd)
                    continue
                # Let an in-flight privileged ZFS command finish. Unknown or
                # foreign-user descendants are never forcibly killed.
                names = {os.path.basename(x) for x in current.argv[:3]}
                may_signal = (current.uid == os.getuid() and bool(current.argv)
                              and pid not in protected_pids and not (names & protected))
                tracked[key] = (fd, current, may_signal)
            live = []
            now = time.monotonic()
            # Give Shard's own shutdown hooks the first opportunity to close
            # transports and verify process-group teardown. Retain pidfds for
            # every descendant even if it is subsequently reparented.
            for key, (fd, p, may_signal) in tracked.items():
                poll = select.poll()
                poll.register(fd, select.POLLIN)
                if poll.poll(0):
                    continue
                live.append(p.pid)
                if not may_signal or p.pid in protected_pids:
                    continue
                # Recheck identity and privileges before every signal.
                current = read_proc(p.pid)
                if not (current and current.start == p.start and current.uid == os.getuid()
                        and current.argv and not ({os.path.basename(x) for x in current.argv[:3]} & protected)):
                    continue
                if key not in signalled:
                    if key in supervisors or now - start >= 35 or not any(
                            (q.pid, q.start) in supervisors
                            for q in procs.values()):
                        try:
                            signal.pidfd_send_signal(fd, signal.SIGTERM)
                            signalled[key] = now
                            print(f'reset: TERM pid {p.pid}', flush=True)
                        except ProcessLookupError:
                            pass
                elif now - signalled[key] >= (35 if key in supervisors else 8):
                    try:
                        signal.pidfd_send_signal(fd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            # Unknown processes using a worker clone are not targets, but
            # their presence must prevent a successful reset.
            unexplained = [p.pid for p in procs.values()
                           if in_worker_tree(root, p.cwd) and p.pid not in selected]
            if unexplained:
                raise RuntimeError(f'unverified processes using worker clones: {unexplained}; clones retained')
            if not live and not selected:
                quiet_since = quiet_since or time.monotonic()
                if time.monotonic() - quiet_since >= .5:
                    return
            else:
                quiet_since = None
            time.sleep(.15)
        raise RuntimeError(f'cannot verify termination of repository processes: {live}; clones retained')
    finally:
        for fd, _, _ in tracked.values():
            os.close(fd)


if __name__ == '__main__':
    try:
        root, script = map(os.path.realpath, sys.argv[1:])
        stop(root, script)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f'reset: {exc}', file=sys.stderr)
        sys.exit(1)
