"""OS interfaces for the queue. Never use kill(pid, 0) on Windows."""

import ctypes
import errno
import os
import stat
import sys
import time
from pathlib import Path

WINDOWS = sys.platform == "win32"
MAC = sys.platform == "darwin"
NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)

if WINDOWS:
    import msvcrt
    from ctypes import wintypes as wt

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (wt.DWORD, wt.BOOL, wt.DWORD)
    kernel.OpenProcess.restype = wt.HANDLE
    kernel.CloseHandle.argtypes = (wt.HANDLE,)
    kernel.WaitForSingleObject.argtypes = (wt.HANDLE, wt.DWORD)
    kernel.WaitForSingleObject.restype = wt.DWORD
    timestamp = ctypes.c_ulonglong
    kernel.GetProcessTimes.argtypes = (wt.HANDLE,) + (ctypes.POINTER(timestamp),) * 4
    kernel.GetSystemTimes.argtypes = (ctypes.POINTER(timestamp),) * 3

    class Memory(ctypes.Structure):
        _fields_ = [
            ("length", wt.DWORD),
            ("load", wt.DWORD),
            ("total", timestamp),
            ("available", timestamp),
            ("unused", timestamp * 5),
        ]
else:
    import fcntl


def state_directory():
    if MAC:
        return f"/private/tmp/vapor-grid-{os.getuid()}"
    if WINDOWS:
        base = os.environ.get("LOCALAPPDATA") or Path.home() / "AppData/Local"
        return str(Path(base) / "Vapor" / "Grid")
    return str(Path.home() / ".local/state/vapor-grid")


def link(st):
    return stat.S_ISLNK(st.st_mode) or bool(
        getattr(st, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def private_directory(path):
    os.makedirs(path, mode=0o700, exist_ok=True)
    st = os.lstat(path)
    if (
        link(st)
        or not stat.S_ISDIR(st.st_mode)
        or (not WINDOWS and (st.st_uid != os.getuid() or st.st_mode & 0o077))
    ):
        raise PermissionError("Grid needs a private queue directory")


def lock(fd, wait=True):
    """The OS releases this lock on close, including after a crash."""
    if not WINDOWS:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
            return True
        except BlockingIOError:
            if wait:
                raise
            return False
    while True:
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return True
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EDEADLK):
                raise
            if not wait:
                return False
            time.sleep(0.02)


def linux_birth(record):
    # The parenthesized name can contain spaces, newlines and closing parentheses.
    fields = record.rsplit(b") ", 1)[1].split()
    return None if fields[0] in (b"Z", b"X") else int(fields[19])


def started(pid):
    if not 0 < pid < 2**32:
        return None
    if not WINDOWS:
        try:
            return linux_birth(Path(f"/proc/{pid}/stat").read_bytes())
        except (FileNotFoundError, ProcessLookupError):
            return None
        except (OSError, IndexError, ValueError):
            return 0  # Unknown is different from dead.
    # SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
    handle = kernel.OpenProcess(0x101000, False, pid)
    if not handle:
        return None if ctypes.get_last_error() == 87 else 0
    try:
        if kernel.WaitForSingleObject(handle, 0) == 0:
            return None
        times = [timestamp() for _ in range(4)]
        if kernel.GetProcessTimes(handle, *(ctypes.byref(t) for t in times)):
            return times[0].value
        return 0
    finally:
        kernel.CloseHandle(handle)


def memory_used():
    """Share of physical memory unavailable to new jobs, excluding reclaimable cache."""
    try:
        if WINDOWS:
            data = Memory()
            data.length = ctypes.sizeof(data)
            if not kernel.GlobalMemoryStatusEx(ctypes.byref(data)):
                return None
            total, free = data.total, data.available
        else:
            fields = dict(
                row.split(":", 1)
                for row in Path("/proc/meminfo").read_text().splitlines()
            )
            total = int(fields["MemTotal"].split()[0])
            free = int(fields["MemAvailable"].split()[0])
        if total > 0 and 0 <= free <= total:
            return (total - free) / total
    except (KeyError, IndexError, OSError, ValueError):
        pass
    return None


def windows_cpu():
    # Kernel time includes idle time. Read a short interval, never a lifetime average.
    def sample():
        counters = [timestamp() for _ in range(3)]
        if not kernel.GetSystemTimes(*(ctypes.byref(t) for t in counters)):
            raise OSError
        return [t.value for t in counters]

    first = sample()
    time.sleep(0.1)
    idle, system, user = (b - a for a, b in zip(first, sample()))
    total = system + user
    return 1 - idle / total if total > 0 and 0 <= idle <= total else None
