import queue
import socket
import subprocess
import threading
import time
from collections import deque
from contextlib import contextmanager


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class Process:
    def __init__(self, command, *, ready_only=False):
        self.command = [str(arg) for arg in command]
        self.process = subprocess.Popen(
            self.command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace", bufsize=1,
        )
        self._lines = queue.Queue()
        self._recent = deque(maxlen=16)
        self._lock = threading.Lock()
        self._reader = threading.Thread(target=self._read, args=(ready_only,), daemon=True)
        self._reader.start()

    def _read(self, ready_only):
        for line in self.process.stdout:
            line = line.rstrip("\r\n")
            with self._lock:
                self._recent.append(line[:512])
            if not ready_only or line.startswith("READY"):
                self._lines.put(line)
        self._lines.put(None)

    def diagnostic(self):
        with self._lock:
            recent = "\n".join(self._recent)
        return f"{self.command[0]} (exit {self.process.poll()})\n{recent}"

    def expect(self, matches, description, timeout=5):
        deadline = time.monotonic() + timeout
        while True:
            try:
                line = self._lines.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty:
                raise TimeoutError(f"Expected {description}\n{self.diagnostic()}") from None
            if line is None:
                raise RuntimeError(f"Exited while awaiting {description}\n{self.diagnostic()}")
            if matches(line):
                return line
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Expected {description}\n{self.diagnostic()}")

    def expect_quiet(self, matches, description, timeout=0.3):
        try:
            line = self.expect(matches, description, timeout)
        except TimeoutError:
            return
        raise AssertionError(f"Unexpected {description}: {line}\n{self.diagnostic()}")

    def stop(self, *, force=False):
        if self.process.poll() is None:
            if force:
                self.process.kill()
            else:
                self.process.terminate()
        try:
            return self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            return self.process.wait(timeout=5)

    def close(self):
        self.stop()
        self._reader.join(timeout=5)
        self.process.stdout.close()


@contextmanager
def ready_process(command, *, ready_only=False):
    process = Process(command, ready_only=ready_only)
    try:
        process.expect(lambda line: line == "READY" or line.startswith("READY "), "READY")
        yield process
    finally:
        process.close()
