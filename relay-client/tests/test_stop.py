"""`stop()` during a long poll: the thread leaves at once and the guard is released.

The incident: under launchd a Worker is stopped while its poll thread is inside
a 25 s long poll. A stop that can only wait for that poll to come back runs out
of budget, leaves the singleton guard held (J1, correctly), and the replacement
Worker stands by for the whole freshness window, about 2.5 minutes, on every
restart. Cutting the long poll short is what lets the join succeed.

Run: python3 tests/test_stop.py
"""
import _bootstrap  # noqa: F401 — distribution root on sys.path
import sys
import tempfile
import threading
import time

from fake_broker import FakeBroker

from ag2_relay_client.client import RelayClient
from ag2_relay_client.credentials import TokenSource
from ag2_relay_client.status import RECONNECTING
from ag2_relay_client.transport import RelayHTTP

fails = 0


def check(cond, name):
    global fails
    print(("  ok   " if cond else "  FAIL ") + name)
    if not cond:
        fails += 1


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    broker.on("POST", "/v1/heartbeat", json={"ok": True})
    # The long poll: held open far longer than any stop budget, but the test
    # can release it afterward if the platform cannot interrupt its read.
    release_poll = threading.Event()
    broker.on("GET", "/v1/tasks", json={"tasks": []},
              delay=lambda: release_poll.wait(20))
    client = RelayClient(TokenSource(token=f"{broker.url}|SECRET"), tmp,
                         instance="test")
    statuses = []
    client.on_status(lambda snap: statuses.append(snap.get("state")))
    client.start()
    check(wait_for(lambda: broker.took("GET", "/v1/tasks")),
          "the poll thread is parked in a long poll")
    time.sleep(0.2)  # well inside the request, past connect

    old_thread = client._thread
    before_stop = len(statuses)  # start() itself reports RECONNECTING once
    started = time.monotonic()
    client.stop(timeout=5.0)
    took = time.monotonic() - started
    lock = client.layout.singleton_path
    released = lock.exists() and lock.read_text().strip() == ""
    if sys.platform == "win32":
        # Winsock's shutdown() does not wake a recv another thread is already
        # blocked in, so on Windows the stop still waits out its join, as it
        # did before. What must hold there is the old invariant: a join that
        # timed out leaves the guard held (B6), never a fast stop that lies.
        check(released == (took < 2.0),
              f"Windows: the guard is released only if the join joined "
              f"({took:.2f}s, released={released})")
    else:
        check(took < 2.0,
              f"stop() returns at once instead of waiting out its join ({took:.2f}s)")
        check(released,
              "the guard is released, so a replacement can poll immediately (J1)")
    check(RECONNECTING not in statuses[before_stop:],
          "a poll cut short by stop() is not reported as a reconnect")
    check(len(broker.took("GET", "/v1/tasks")) == 1,
          "and no second poll leaves after the stop")
    release_poll.set()
    old_thread.join(5)
    check(not old_thread.is_alive(), "the stopped thread leaves before cleanup")
    client.stop()

with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    # A restarted client polls normally: the abort is fresh on every start.
    broker.on("POST", "/v1/heartbeat", json={"ok": True})
    release_poll = threading.Event()
    broker.on("GET", "/v1/tasks", json={"tasks": []},
              delay=lambda: release_poll.wait(20))
    client = RelayClient(TokenSource(token=f"{broker.url}|SECRET"), tmp,
                         instance="test")
    client.start()
    wait_for(lambda: broker.took("GET", "/v1/tasks"))
    time.sleep(0.2)
    old_thread = client._thread
    client.stop(timeout=5.0)
    # Winsock may not interrupt the read: the fresh-abort assertion is about
    # a restart *after* the old poller exits, not permission to overlap it.
    release_poll.set()
    old_thread.join(5)
    check(not old_thread.is_alive(), "the old poll thread has exited before restart")
    broker.on("GET", "/v1/tasks", json={"tasks": []})
    client.start()
    check(wait_for(lambda: len(broker.took("GET", "/v1/tasks")) >= 3),
          "after a stop, start() polls again: the old abort does not linger")
    client.stop(timeout=5.0)

# #58: a same-object restart cannot clear the old poller's stop event or
# replace its abort until that poller has actually left. As in B6, place the
# blocked GET behind a socketless transport (the abort cannot wake it). Events
# establish the phase instead of relying on the speed of a slow CI machine.
class _GatedGet:
    def __init__(self, inner):
        self.inner = inner
        self.entered = threading.Event()
        self.release = threading.Event()
        self.overlap = threading.Event()
        self.lock = threading.Lock()
        self.threads = []
        self.active = 0
        self.on_first = None

    @property
    def base_url(self):
        return self.inner.base_url

    def get(self, path, params=None, timeout=None):
        if path != "/v1/tasks":
            return self.inner.get(path, params=params, timeout=timeout)
        with self.lock:
            self.threads.append(threading.current_thread())
            first = len(self.threads) == 1
            self.active += 1
            if self.active > 1:
                self.overlap.set()
        try:
            if first and self.on_first is not None:
                self.on_first()
            self.entered.set()
            if not self.release.wait(10):
                raise TimeoutError("test did not release the gated GET")
            return {"tasks": []}
        finally:
            with self.lock:
                self.active -= 1

    def post(self, path, payload=None, timeout=None):
        return self.inner.post(path, payload, timeout=timeout)


for self_stop, singleton in ((False, True), (True, True), (False, False)):
    label = ("self-stop" if self_stop else "timed-out stop") + (
        " (singleton off)" if not singleton else "")
    with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
        broker.on("POST", "/v1/heartbeat", json={"ok": True})
        credentials = TokenSource(token=f"{broker.url}|SECRET")
        gated = _GatedGet(RelayHTTP(credentials))
        client = RelayClient(credentials, tmp, instance="test", http=gated,
                             idle_gap=0.01, singleton=singleton)
        if self_stop:
            gated.on_first = lambda: client.stop(timeout=0.01)
        client.start()
        try:
            if not gated.entered.wait(5):
                check(False, f"{label}: poll reached the gate")
                continue
            old = gated.threads[0]
            if not self_stop:
                client.stop(timeout=0.01)
            check(old.is_alive(), f"{label}: original poller is alive")
            guard = client.layout.singleton_path
            if singleton:
                check(bool(guard.read_text().strip()),
                      f"{label}: singleton guard stays held")
            try:
                client.start()
            except RuntimeError:
                refused = True
            else:
                refused = False
            check(refused, f"{label}: restart is refused while the old poller lives")
            # On the old source, a second poller is already inside the GET.
            # Wait for its entry only on the negative path, never on success.
            if not refused:
                gated.overlap.wait(5)
            check(not gated.overlap.is_set(), f"{label}: no simultaneous GETs")
            if refused:
                client.stop(timeout=0.01)
                if singleton:
                    check(bool(guard.read_text().strip()),
                          f"{label}: repeat stop still holds the guard")
                gated.release.set()
                old.join(5)
                check(not old.is_alive(), f"{label}: original poller leaves")
                before_restart = len(gated.threads)
                client.start()
                check(wait_for(lambda: len(gated.threads) > before_restart),
                      f"{label}: restart polls after the old thread exits")
                client.stop()
                if singleton:
                    check(guard.read_text().strip() == "",
                          f"{label}: clean stop releases the guard")
        finally:
            # Even the unfixed version may have two live threads. Release and
            # join them both before deleting the broker/state fixture.
            gated.release.set()
            client.stop()
            for thread in set(gated.threads):
                thread.join(5)

print("\n" + ("PASS — stop green" if fails == 0 else f"FAIL — {fails} failing"))
raise SystemExit(1 if fails else 0)
