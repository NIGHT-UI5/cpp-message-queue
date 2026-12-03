import argparse
import signal
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path

from processes import free_port, ready_process


class Scenario:
    def __init__(self, binaries, database):
        self.binaries = binaries
        self.database = database
        self.address = f"127.0.0.1:{free_port()}"

    def broker(self):
        return ready_process([
            self.binaries / "broker", "--listen", self.address, "--db", self.database,
        ])

    def consumer(self, exchange, mode, name, binding, *, hold=False):
        command = [
            self.binaries / "consumer", "--addr", self.address, "--exchange", exchange,
            "--exchange-type", mode, "--queue", name, "--binding-key", binding,
            "--prefetch", "1",
        ]
        if hold:
            command.append("--hold-ack")
        return ready_process(command)

    def publish(self, exchange, routing, message_id, *, body="payload", error=None):
        result = subprocess.run([
            self.binaries / "producer", "--addr", self.address, "--exchange", exchange,
            "--routing-key", routing, "--message-id", message_id, "--body", body,
        ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=10)
        if error:
            assert result.returncode == 1 and error in result.stdout, result.stdout
        else:
            assert result.returncode == 0, result.stdout
            assert f'CONFIRM message_id="{message_id}"' in result.stdout, result.stdout

    def select(self, sql):
        with closing(sqlite3.connect(self.database)) as db:
            return db.execute(sql).fetchall()


def delivery(consumer, message_id, *, redelivered=False):
    marker = f'message_id="{message_id}" redelivered={str(redelivered).lower()} '
    return consumer.expect(
        lambda line: line.startswith("DELIVERY ") and marker in line, f"delivery of {message_id}",
    )


def acknowledged(consumer, message_id):
    consumer.expect(
        lambda line: line.startswith("ACK ") and line.endswith(f'message_id="{message_id}"'),
        f"ACK of {message_id}",
    )


def quiet(consumer):
    consumer.expect_quiet(lambda line: line.startswith("DELIVERY "), "delivery")


def routing(scenario):
    with scenario.broker():
        with scenario.consumer("direct", "direct", "inbox", "selected") as inbox:
            scenario.publish("missing", "selected", "missing", error="NOT_FOUND")
            scenario.publish("direct", "other", "miss", error="UNROUTABLE")
            scenario.publish("direct", "selected", "direct-1")
            assert 'body="payload"' in delivery(inbox, "direct-1")
            acknowledged(inbox, "direct-1")
            quiet(inbox)

        with (
            scenario.consumer("news", "fanout", "east", "") as east,
            scenario.consumer("news", "fanout", "west", ".ignored.") as west,
        ):
            scenario.publish("news", "any.key", "fanout-1")
            for consumer in (east, west):
                delivery(consumer, "fanout-1")
                acknowledged(consumer, "fanout-1")

    assert scenario.select("SELECT count(*) FROM messages") == [(0,)]


def slow_consumer(scenario):
    with scenario.broker(), scenario.consumer("work", "direct", "jobs", "run", hold=True) as slow:
        scenario.publish("work", "run", "held")
        delivery(slow, "held")
        with scenario.consumer("work", "direct", "jobs", "run") as fast:
            for message_id in ("next-1", "next-2"):
                scenario.publish("work", "run", message_id)
                delivery(fast, message_id)
                acknowledged(fast, message_id)
            quiet(slow)
            slow.stop()
            delivery(fast, "held", redelivered=True)
            acknowledged(fast, "held")
    assert scenario.select("SELECT count(*) FROM queue_entries") == [(0,)]


def crash_recovery(scenario):
    with (
        scenario.broker() as broker,
        scenario.consumer("orders", "topic", "points", "order.*") as points,
        scenario.consumer("orders", "topic", "notice", "order.paid", hold=True) as notice,
    ):
        body = '{"order_id":42}'
        scenario.publish("orders", "order.paid", "pay-001", body=body)
        delivery(points, "pay-001")
        delivery(notice, "pay-001")
        acknowledged(points, "pay-001")
        assert scenario.select(
            "SELECT e.queue_name, m.message_id, m.body FROM queue_entries AS e "
            "JOIN messages AS m ON e.message_row_id = m.row_id ORDER BY e.entry_id"
        ) == [("notice", "pay-001", body.encode())]
        assert broker.stop(force=True) == -signal.SIGKILL

    with (
        scenario.broker(),
        scenario.consumer("orders", "topic", "points", "order.*") as points,
        scenario.consumer("orders", "topic", "notice", "order.paid") as notice,
    ):
        delivery(notice, "pay-001", redelivered=True)
        acknowledged(notice, "pay-001")
        quiet(points)
        assert scenario.select("SELECT count(*) FROM messages") == [(0,)]
        assert scenario.select("SELECT count(*) FROM queue_entries") == [(0,)]

    with (
        scenario.broker(),
        scenario.consumer("orders", "topic", "points", "order.*") as points,
        scenario.consumer("orders", "topic", "notice", "order.paid") as notice,
    ):
        quiet(points)
        quiet(notice)
        assert scenario.select("SELECT count(*) FROM messages") == [(0,)]
        assert scenario.select("SELECT count(*) FROM queue_entries") == [(0,)]


def main():
    parser = argparse.ArgumentParser(description="Run the message queue process-level tests.")
    parser.add_argument("--bin-dir", type=Path, default=Path(__file__).resolve().parents[1] / "build")
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="cpp-mq-e2e-") as temporary:
        for test in (routing, slow_consumer, crash_recovery):
            scenario = Scenario(args.bin_dir.resolve(), Path(temporary) / f"{test.__name__}.db")
            test(scenario)
            print(f"{test.__name__}: passed", flush=True)


if __name__ == "__main__":
    main()
