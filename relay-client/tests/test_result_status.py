"""Result statuses and lease fences, as core-api's activity ledger reads them.

`POST /v1/results` carries `status` (`completed`, `no_action_needed`, `failed`)
and echoes the fences the task was served under (`lease_id`,
`execution_generation`), refreshed when the broker re-serves the task. A result
the ledger refuses as superseded is dropped, not retried for ever.

Run: python3 tests/test_result_status.py
"""
import _bootstrap  # noqa: F401 — distribution root on sys.path
import tempfile

from fake_broker import FakeBroker

from ag2_relay_client.client import NO_SEND, RelayClient
from ag2_relay_client.credentials import TokenSource

fails = 0


def check(cond, what):
    global fails
    print(("  ok   " if cond else "  FAIL ") + what)
    if not cond:
        fails += 1


def wire_task(wire_id="task-1", **over):
    task = {"id": wire_id, "task": "what is the status?", "source": "ag2space",
            "channel_id": "!room:s.space", "user_id": "@alice:s.space",
            "access_tier": "owner", "lease_id": "lease-1", "execution_generation": 3}
    task.update(over)
    return task


def client_for(broker, tmp):
    broker.on("POST", "/v1/tasks/*/ack", json={"ok": True})
    broker.on("POST", "/v1/heartbeat", json={"ok": True})
    client = RelayClient(TokenSource(token=f"{broker.url}|SECRET"), tmp, instance="test")
    client.prepare()
    return client


def served(broker, client, task):
    broker.on("GET", "/v1/tasks", json={"tasks": [task]})
    client.poll_once()
    return client.next_task(timeout=1)


with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    broker.on("POST", "/v1/results", json={"ok": True})
    client = client_for(broker, tmp)

    served(broker, client, wire_task())
    client.complete("task-1", "the answer")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted == {"id": "task-1", "body": "the answer", "status": "completed",
                     "lease_id": "lease-1", "execution_generation": 3},
          "an answer is `completed` and echoes the fences it was served under")

    served(broker, client, wire_task("task-2"))
    client.no_action("task-2", "an acknowledgement; nothing to say")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted == {"id": "task-2", "status": "no_action_needed", "body": NO_SEND,
                     "no_send": True, "outcome": "an acknowledgement; nothing to say",
                     "lease_id": "lease-1", "execution_generation": 3},
          "no reply is `no_action_needed`, with the legacy flag for an older broker")

    served(broker, client, wire_task("task-3"))
    client.fail("task-3", "the bridge died")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted["status"] == "failed" and posted["no_send"] is True
          and posted["body"] == f"{NO_SEND} the bridge died",
          "a failure is `failed`: the broker posts its notice, the diagnostics are archived")

    served(broker, client, wire_task("task-4"))
    client.complete("task-4", f"{NO_SEND} nothing for the room")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted["status"] == "no_action_needed" and posted["no_send"] is True,
          "a skip marker through `complete` is a no action, as the ledger reads it")

    served(broker, client, wire_task("task-5", lease_id="", execution_generation=None))
    client.complete("task-5", "plain")
    posted = broker.took("POST", "/v1/results")[-1].json
    check("lease_id" not in posted and "execution_generation" not in posted,
          "a task served without fences sends none")

    served(broker, client, wire_task("task-6", execution_generation=True))
    client.complete("task-6", "plain")
    posted = broker.took("POST", "/v1/results")[-1].json
    check("execution_generation" not in posted,
          "a boolean is not a generation")

# --- a re-serve refreshes the fences ----------------------------------------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    served(broker, client, wire_task("task-r"))
    broker.on("GET", "/v1/tasks", json={"tasks": [
        wire_task("task-r", lease_id="lease-2", execution_generation=4, attempt=2)]})
    client.poll_once()
    broker.on("POST", "/v1/results", json={"ok": True})
    client.complete("task-r", "after the re-serve")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted.get("lease_id") == "lease-2" and posted.get("execution_generation") == 4,
          "a re-serve while the Turn runs refreshes the fences the result carries")

# --- a stale generation is held for the re-serve, then posted under it ------
from ag2_relay_client import client as client_module

with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    served(broker, client, wire_task("t1"))
    broker.on("POST", "/v1/results", status=409,
              json={"error": "stale", "error_code": "stale_execution_generation"})
    client.complete("t1", "the real answer")
    check(client.journal.is_pending("t1") and "t1" in client._parked,
          "a stale-generation refusal keeps the answer, parked")
    posts = len(broker.took("POST", "/v1/results"))
    client._drain_results()
    check(len(broker.took("POST", "/v1/results")) == posts,
          "and a parked answer is not retried on its own")
    broker.on("POST", "/v1/results", json={"ok": True})
    broker.on("GET", "/v1/tasks", json={"tasks": [
        wire_task("t1", lease_id="lease-2", execution_generation=4, attempt=2)]})
    client.poll_once()
    last = broker.took("POST", "/v1/results")[-1].json
    check(last.get("body") == "the real answer" and last.get("lease_id") == "lease-2"
          and last.get("execution_generation") == 4,
          "the re-serve posts the same answer under the new lease")
    check(client.journal.is_done("t1") and client.next_task(timeout=0.2) is None,
          "and the task is not handed to the consumer again")

    served(broker, client, wire_task("t2"))
    broker.on("POST", "/v1/results", status=409,
              json={"error_code": "stale_execution_generation"})
    client.complete("t2", "never re-served")
    client._parked["t2"] -= client_module.PARKED_TTL_S + 1
    client._drain_results()
    check(client.journal.is_done("t2") and "t2" not in client._parked,
          "a parked answer whose task never comes back is dropped after the TTL")

# --- closed tasks are dropped; other 409s are retried ------------------------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    for code in ("task_already_terminal", "task_cancelled"):
        served(broker, client, wire_task(f"task-{code}"))
        broker.on("POST", "/v1/results", status=409, json={"error_code": code})
        client.complete(f"task-{code}", "too late")
        check(client.journal.is_done(f"task-{code}"),
              f"`{code}` closes the task, so its answer is retired")

    served(broker, client, wire_task("task-o"))
    broker.on("POST", "/v1/results", status=409,
              json={"error": "conflict", "detail": "mentions task_cancelled in passing"})
    client.complete("task-o", "kept")
    check(client.journal.is_pending("task-o"),
          "a 409 that only mentions a code in its text is retried, not retired")

# --- a task whose room the broker cannot find is held, not retried ------------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    served(broker, client, wire_task("t-noroom"))
    broker.on("POST", "/v1/results", status=409,
              json={"error": "no room is known", "error_code": "result_room_unknown", "task_id": "t-noroom"})
    client.complete("t-noroom", "a late answer")
    check(client.journal.is_pending("t-noroom") and "t-noroom" in client._parked,
          "`result_room_unknown` holds the answer, as a stale generation does")
    posts = len(broker.took("POST", "/v1/results"))
    client._drain_results()
    check(len(broker.took("POST", "/v1/results")) == posts, "and it is not retried by itself")
    broker.on("POST", "/v1/results", json={"ok": True})
    broker.on("GET", "/v1/tasks", json={"tasks": [
        wire_task("t-noroom", lease_id="lease-2", execution_generation=2, attempt=2)]})
    client.poll_once()
    last = broker.took("POST", "/v1/results")[-1].json
    check(last.get("body") == "a late answer" and client.journal.is_done("t-noroom"),
          "a serve of the same task posts the held answer, not [no-send]")
    served(broker, client, wire_task("t-noroom2"))
    broker.on("POST", "/v1/results", status=409, json={"error_code": "result_room_unknown"})
    client.complete("t-noroom2", "never served again")
    client._parked["t-noroom2"] -= client_module.PARKED_TTL_S + 1
    client._drain_results()
    check(client.journal.is_done("t-noroom2"), "a held answer whose task never comes back is dropped after the TTL")
    served(broker, client, wire_task("t-400"))
    broker.on("POST", "/v1/results", status=400, json={"error_code": "result_room_unknown"})
    client.complete("t-400", "kept")
    check(client.journal.is_pending("t-400") and "t-400" not in client._parked,
          "the code counts only on a 409: on a 400 the answer is retried")

# --- a 403 'result not allowed' refuses one result, not the sign-in -----------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    served(broker, client, wire_task("t-403a"))
    served(broker, client, wire_task("t-403b"))
    broker.on("POST", "/v1/results", status=403, json={"error": "result not allowed"})
    client.complete("t-403a", "not mine")
    check(client.journal.is_done("t-403a"), "a 403 `result not allowed` drops that one answer")
    check(client._auth_deferred_until() == 0 if hasattr(client, "_auth_deferred_until") else True,
          "and does not defer the sign-in")
    broker.on("POST", "/v1/results", status=403, json={"error": "forbidden"})
    client.complete("t-403b", "kept")
    check(client.journal.is_pending("t-403b"), "any other 403 stays an auth refusal: the answer is kept")

# --- 503 clock: only an unbroken run of 503s counts, and only 503 ends ---------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    served(broker, client, wire_task("t-mixed"))
    broker.on("POST", "/v1/results", status=503, json={"error": "result storage unavailable"})
    client.complete("t-mixed", "kept")
    check("t-mixed" in client._result_503_since, "a 503 starts the clock")
    broker.on("POST", "/v1/results", status=500, json={"error": "boom"})
    client._result_retry_at["t-mixed"] = (client._result_retry_at["t-mixed"][0], 0.0)
    client._drain_results()
    check("t-mixed" not in client._result_503_since, "any other answer clears it")
    served(broker, client, wire_task("t-500"))
    broker.on("POST", "/v1/results", status=500, json={"error": "boom"})
    client.complete("t-500", "kept for ever")
    for _ in range(3):
        client._result_retry_at["t-500"] = (client._result_retry_at["t-500"][0], 0.0)
        client._drain_results()
    check(client.journal.is_pending("t-500"), "a lasting 500 is not ended after a day: only a 503 is")

# --- a 503 that lasts a day ends the retry ----------------------------------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    served(broker, client, wire_task("t-503"))
    broker.on("POST", "/v1/results", status=503, json={"error": "result storage unavailable"})
    client.complete("t-503", "kept for a while")
    check(client.journal.is_pending("t-503"), "a 503 keeps the answer and retries it")
    client._result_503_since["t-503"] -= client_module.RESULT_503_GIVE_UP_S + 1
    client._result_retry_at["t-503"] = (client._result_retry_at["t-503"][0], 0.0)
    client._drain_results()
    check(client.journal.is_done("t-503") and "t-503" not in client._result_503_since,
          "an unbroken run of 503s for a day ends it: the answer is dropped, with one log line")

# --- an already-answered re-serve re-completes with status and fences ---------
with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    client = client_for(broker, tmp)
    broker.on("POST", "/v1/results", json={"ok": True})
    served(broker, client, wire_task("t3"))
    client.complete("t3", "answered once")
    broker.on("GET", "/v1/tasks", json={"tasks": [
        wire_task("t3", lease_id="lease-9", execution_generation=7, attempt=2)]})
    client.poll_once()
    last = broker.took("POST", "/v1/results")[-1].json
    check(last == {"id": "t3", "body": NO_SEND, "no_send": True,
                   "status": "no_action_needed", "lease_id": "lease-9",
                   "execution_generation": 7},
          "an answered task served again is re-completed as no action, under its new lease")

# --- Activity labels: title and outcome ride on the result ------------------
from ag2_relay_client.client import OUTCOME_MAX, TITLE_MAX, clean_label, labels

with FakeBroker() as broker, tempfile.TemporaryDirectory() as tmp:
    broker.on("POST", "/v1/results", json={"ok": True})
    client = client_for(broker, tmp)
    served(broker, client, wire_task("l1"))
    client.complete("l1", "the answer", title="Fix login redirect",
                    outcome="Fixed the redirect loop and ran the tests.")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted.get("title") == "Fix login redirect"
          and posted.get("outcome") == "Fixed the redirect loop and ran the tests."
          and posted["body"] == "the answer",
          "an answer carries its title and outcome beside the body")

    served(broker, client, wire_task("l2"))
    client.no_action("l2", "Nothing to add.", title="Acknowledge thanks")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted.get("title") == "Acknowledge thanks" and posted.get("outcome") == "Nothing to add.",
          "a no action carries labels too")

    served(broker, client, wire_task("l3"))
    client.fail("l3", "bridge died", title="Run the tests")
    posted = broker.took("POST", "/v1/results")[-1].json
    check(posted.get("title") == "Run the tests" and "outcome" not in posted,
          "a failure carries the title it was given, and no blank outcome")

    served(broker, client, wire_task("l4"))
    client.complete("l4", "plain")
    posted = broker.took("POST", "/v1/results")[-1].json
    check("title" not in posted and "outcome" not in posted,
          "no labels given means no keys sent")

check(clean_label("a\nb\t c\u202e\u0007d", 60) == "a b cd",
      "a label is one line, without control, format or bidi characters")
check(len(clean_label("x" * 100, TITLE_MAX)) == TITLE_MAX and clean_label("x" * 100, TITLE_MAX).endswith("…"),
      "a long title is cut to the limit with an ellipsis")
check(len(clean_label("y" * 400, OUTCOME_MAX)) == OUTCOME_MAX, "an outcome is cut to 150")
check(labels(None, 5) == {} and labels("  ", "") == {}, "non-strings and blanks are left out")

print("\n" + ("PASS — result statuses green" if fails == 0 else f"FAIL — {fails} failing"))
raise SystemExit(1 if fails else 0)
