import argparse
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "tests"))

from processes import free_port, ready_process


def run_producer(command, expected):
    result = subprocess.run(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120,
    )
    lines = result.stdout.splitlines()
    stats = next((line for line in lines if line.startswith("STATS ")), None)
    values = next((line for line in lines if line.startswith("LATENCIES_US")), None)
    if stats is None or values is None:
        raise RuntimeError(f"Producer statistics missing (exit {result.returncode})\n{result.stdout}")

    fields = dict(word.split("=", 1) for word in stats.split()[1:])
    confirmed = int(fields["confirmed"])
    errors = int(fields["errors"])
    busy = int(fields["busy"])
    samples = [float(sample) / 1000.0 for sample in values.split()[1:]]
    if (
        int(fields["attempted"]) != expected
        or confirmed + errors + busy != expected
        or confirmed != len(samples)
        or result.returncode != int(bool(errors or busy))
    ):
        raise RuntimeError(f"Inconsistent producer statistics (exit {result.returncode})\n{stats}")
    return confirmed, errors, busy, samples


def wait_for_acks(database, consumers):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for consumer in consumers:
            if consumer.process.poll() is not None:
                raise RuntimeError(f"Consumer exited during benchmark\n{consumer.diagnostic()}")
        with closing(sqlite3.connect(database)) as db:
            entries, bodies = db.execute(
                "SELECT (SELECT count(*) FROM queue_entries), (SELECT count(*) FROM messages)"
            ).fetchone()
        if entries == 0 and bodies == 0:
            return
        time.sleep(0.02)
    raise TimeoutError(f"Consumers did not drain all messages ({entries} entries, {bodies} bodies)")


def percentile(samples, percent):
    if not samples:
        return 0.0
    rank = (len(samples) * percent + 99) // 100
    return samples[rank - 1]


def measure(args, database, batch_size, linger_ms):
    address = f"127.0.0.1:{free_port()}"
    broker = [
        args.bin_dir / "broker", "--listen", address, "--db", database,
        "--sync-mode", "full", "--batch-size", str(batch_size), "--linger-ms", str(linger_ms),
    ]
    consumer = [
        args.bin_dir / "consumer", "--addr", address, "--exchange", "benchmark",
        "--exchange-type", "direct", "--queue", "jobs", "--binding-key", "send",
        "--prefetch", str(args.prefetch),
    ]
    producer = [
        args.bin_dir / "producer", "--addr", address, "--exchange", "benchmark",
        "--routing-key", "send", "--body", "x" * args.body_bytes,
        "--count", str(args.messages_per_producer), "--latency-samples",
    ]

    with ExitStack() as processes:
        processes.enter_context(ready_process(broker, ready_only=True))
        consumers = [
            processes.enter_context(ready_process(consumer, ready_only=True))
            for _ in range(args.consumers)
        ]
        with ThreadPoolExecutor(max_workers=args.producers) as pool:
            started = time.perf_counter()
            jobs = [
                pool.submit(
                    run_producer, producer + ["--message-id", f"producer-{index}"],
                    args.messages_per_producer,
                )
                for index in range(args.producers)
            ]
            results = [job.result() for job in jobs]
            elapsed = time.perf_counter() - started
        wait_for_acks(database, consumers)

    confirmed = sum(result[0] for result in results)
    errors = sum(result[1] for result in results)
    busy = sum(result[2] for result in results)
    samples = sorted(sample for result in results for sample in result[3])
    return confirmed / elapsed, percentile(samples, 50), percentile(samples, 99), confirmed, errors, busy


def positive_integer(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def main():
    parser = argparse.ArgumentParser(description="Compare single commits with Group Commit.")
    parser.add_argument("--bin-dir", type=Path, default=PROJECT / "build-release")
    parser.add_argument("--producers", type=positive_integer, default=4)
    parser.add_argument("--consumers", type=positive_integer, default=2)
    parser.add_argument("--messages-per-producer", type=positive_integer, default=1500)
    parser.add_argument("--body-bytes", type=positive_integer, default=1024)
    parser.add_argument("--prefetch", type=positive_integer, default=32)
    args = parser.parse_args()
    args.bin_dir = args.bin_dir.resolve()
    print(
        f"producers={args.producers} consumers={args.consumers} "
        f"messages_per_producer={args.messages_per_producer} body_bytes={args.body_bytes} "
        f"prefetch={args.prefetch} sync_mode=full",
        flush=True,
    )
    modes = (("Single (1, 0 ms)", 1, 0), ("Group (64, 2 ms)", 64, 2))
    with tempfile.TemporaryDirectory(prefix="confirm-bench-", dir=args.bin_dir) as directory:
        summaries = [
            (name, measure(args, Path(directory) / f"mode-{batch}.db", batch, linger))
            for name, batch, linger in modes
        ]

    print("| Mode | Confirm QPS | P50 (ms) | P99 (ms) | Confirmed | Errors | BUSY |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for name, (qps, p50, p99, confirmed, errors, busy) in summaries:
        print(f"| {name} | {qps:.2f} | {p50:.3f} | {p99:.3f} | {confirmed} | {errors} | {busy} |")
    return int(any(result[4] or result[5] for _, result in summaries))


if __name__ == "__main__":
    sys.exit(main())
