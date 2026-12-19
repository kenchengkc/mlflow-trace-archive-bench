"""macOS process accounting and PostgreSQL checkpoint times for storage replays."""
import ctypes
import errno
import os
import re
import sys
from time import perf_counter_ns, time_ns


class _Usage(ctypes.Structure):
    # Darwin <sys/resource.h>, struct rusage_info_v4. Keep the complete ABI size.
    _fields_ = [
        ("uuid", ctypes.c_uint8 * 16),
        ("cpu_and_memory", ctypes.c_uint64 * 8),
        ("started", ctypes.c_uint64),
        ("exit_and_children", ctypes.c_uint64 * 7),
        ("reads", ctypes.c_uint64),
        ("writes", ctypes.c_uint64),
        ("qos_and_billing", ctypes.c_uint64 * 9),
        ("logical", ctypes.c_uint64),
        ("remaining", ctypes.c_uint64 * 7),
    ]


class DiskCounters:
    """Read only the replay, sampler and its dedicated PostgreSQL cluster."""
    def __init__(self, observer):
        if sys.platform != "darwin":
            raise RuntimeError("The process I/O study requires macOS")
        import psutil

        self.read = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
        self.read.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.POINTER(_Usage))
        self.fixed = {os.getppid(): "replay", os.getpid(): "sampler",
                      psutil.Process(observer).ppid(): "postmaster", observer: "observer"}
        self.roles = {}
        self.started = {}

    def snapshot(self, cursor):
        cursor.execute("SELECT pid, backend_type FROM pg_stat_activity")
        processes = dict(cursor.fetchall()) | self.fixed
        result = {}
        usage = _Usage()
        for pid, role in processes.items():
            if self.read(pid, 4, ctypes.byref(usage)):
                error = ctypes.get_errno()
                if error == errno.ESRCH and role not in ("checkpointer", "replay"):
                    continue
                raise OSError(error, os.strerror(error))
            if self.started.setdefault(pid, usage.started) != usage.started:
                raise RuntimeError("Process ID reused during the I/O study")
            self.roles[pid] = role
            result[pid] = [usage.reads, usage.writes, usage.logical]
        return result


def clock_offset():
    """Map PostgreSQL Unix timestamps to the monotonic replay clock."""
    before = perf_counter_ns()
    unix = time_ns()
    return unix - (before + perf_counter_ns()) // 2


def checkpoint_events(log, epoch, elapsed, offsets):
    """Keep only checkpoint log messages. Validate the logger with an untimed CHECKPOINT."""
    if max(offsets) - min(offsets) > 1_000_000:
        raise RuntimeError("Wall clock moved by more than 1 ms during sampling")
    events = []
    control = False
    for stamp, pid, message in re.findall(
        r"^(\d+\.\d{3})/(\d+)/LOG:\s+(checkpoint (?:starting|complete): .+)$", log, re.MULTILINE
    ):
        ns = int(stamp.replace(".", "")) * 1_000_000 - offsets[0] - epoch
        if ns > elapsed and message.startswith("checkpoint starting:") and "force" in message:
            control = True
        if 0 <= ns <= elapsed:
            events.append({"ns": ns, "pid": int(pid), "message": message})
    if not control:
        raise RuntimeError("Missing post-replay checkpoint in server log")
    return {"checkpoints": events, "clock_spread_ns": max(offsets) - min(offsets)}


class PageProbe:
    """Compare modified pages in the first TOAST segment and an unrelated file on the same volume."""
    stride = 32 * 2**20

    def __init__(self, root, path, segment, stack):
        import mmap
        from tempfile import TemporaryFile

        self.lib = ctypes.CDLL(None, use_errno=True)
        self.lib.mmap.restype = ctypes.c_void_p
        self.page = mmap.PAGESIZE
        # Inspect status only. Never fault in the relation or write to its mapping.
        with (root / "data" / path).open("rb") as source:
            self.addr = self.lib.mmap(None, ctypes.c_size_t(segment), mmap.PROT_READ, mmap.MAP_SHARED,
                                      source.fileno(), 0)
        if self.addr == ctypes.c_void_p(-1).value:
            raise OSError(ctypes.get_errno(), "Cannot map TOAST segment")
        stack.callback(self.lib.munmap, ctypes.c_void_p(self.addr), ctypes.c_size_t(segment))
        marker = stack.enter_context(TemporaryFile(dir=root))
        marker.truncate(self.page)
        self.marker = stack.enter_context(mmap.mmap(marker.fileno(), self.page))
        self.marker[0] = 1

    def _flags(self, address):
        flags = ctypes.c_uint8()
        if self.lib.mincore(address, self.page, ctypes.byref(flags)):
            raise OSError(ctypes.get_errno(), "Cannot inspect mapped page")
        return flags.value

    def sample(self, size):
        # Darwin MINCORE_INCORE = 1, MINCORE_MODIFIED = 4. Sample only complete pages.
        before = perf_counter_ns()
        flags = [self._flags(ctypes.c_void_p(self.addr + offset))
                 for offset in range(0, size - self.page + 1, self.stride)]
        marker = self._flags(ctypes.byref(ctypes.c_char.from_buffer(self.marker)))
        if not (marker & 4):
            self.marker[0] ^= 1
        return [before, perf_counter_ns(), marker, flags]
