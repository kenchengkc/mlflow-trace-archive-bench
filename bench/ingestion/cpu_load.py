"""Run independent CPU workers between the OTLP warmup barrier and the last reply."""
from contextlib import ExitStack, contextmanager
import json
from select import select
import subprocess
import sys
from time import perf_counter_ns, process_time_ns


MAX_SECONDS = 60


def worker():
    print("ready", flush=True)
    mode = sys.stdin.readline().strip()
    if mode not in ("loaded", "control"):
        return
    start = perf_counter_ns()
    cpu = process_time_ns()
    deadline = start + MAX_SECONDS * 10**9
    # Closing the parent's pipe also stops the worker if the replay fails.
    while not select([sys.stdin], [], [], 0 if mode == "loaded" else MAX_SECONDS)[0]:
        if perf_counter_ns() >= deadline:
            raise TimeoutError("CPU trial exceeded its safety limit")
        for _ in range(16):
            sum(range(20_000))
    print(json.dumps([start, perf_counter_ns(), process_time_ns() - cpu]))


class Load:
    def __init__(self, children, mode):
        self.children = children
        self.mode = mode

    def start(self, epoch):
        self.epoch = epoch
        for child in self.children:
            child.stdin.write(self.mode + "\n")
            child.stdin.flush()

    def finish(self):
        for child in self.children:
            child.stdin.close()
        self.samples = []
        for child in self.children:
            if child.wait(timeout=5):
                raise RuntimeError("CPU worker failed")
            start, end, cpu = json.loads(child.stdout.readline())
            self.samples.append({"start_ns": start - self.epoch, "end_ns": end - self.epoch, "cpu_ns": cpu})


@contextmanager
def workers(count, mode):
    with ExitStack() as stack:
        children = []
        for _ in range(count):
            child = stack.enter_context(subprocess.Popen(
                [sys.executable, "-BS", __file__], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
            stack.callback(child.kill)  # Reap unfinished workers even if the replay fails.
            children.append(child)
        for child in children:
            if not select([child.stdout], [], [], 10)[0] or child.stdout.readline().strip() != "ready":
                raise RuntimeError("CPU worker did not start")
        yield Load(children, mode)


if __name__ == "__main__":
    worker()
