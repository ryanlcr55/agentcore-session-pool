"""The exporters: CloudWatch embedded metric format and OpenTelemetry. Run: pytest"""

from __future__ import annotations

import json
import os
import select
import subprocess
import sys
import threading
import time
import unittest
from unittest import mock

from agentcore_session_pool import MemoryStore, SessionPool, StoreUnavailable, from_dict, telemetry
from agentcore_session_pool.telemetry import EmfReporter, instrument_opentelemetry
from support import Clock, FakeRuntime, make

try:
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader
except ImportError:  # the [otel] extra is optional, and so are its tests
    MeterProvider = None

ARN = "arn:aws:bedrock-agentcore:ap-northeast-1:123456789012:runtime/my_agent-AbCdEf1234"
CLOUDWATCH_UNITS = {"Seconds", "Count", "None"}  # the ones this library may use
SESSIONS = "agentcore.session_pool.session.count"
STATE = "agentcore.session_pool.session.state"


class NoSnapshot(MemoryStore):
    """A store whose view of the pool cannot be read, as when Redis is down."""

    def __init__(self, error=None):
        super().__init__()
        self.error, self.down = error or StoreUnavailable("redis is down"), False

    def state(self, idle_cutoff, age_cutoff):
        if self.down:
            raise self.error
        return super().state(idle_cutoff, age_cutoff)


def pool_for(arn):
    """A pool whose config names a runtime, which support.make() leaves out."""
    config = from_dict(
        {"runtime": {"arn": arn, "region": "ap-northeast-1"}, "pool": {"capacity": 3}}
    )
    clock = Clock()
    return SessionPool(config, FakeRuntime(), clock=clock, background_threads=0), clock


def borrow_and_return(pool, times=1):
    for _ in range(times):
        pool.release(pool.acquire())


def metrics_of(doc):
    (directive,) = doc["_aws"]["CloudWatchMetrics"]
    return {m["Name"]: m.get("Unit") for m in directive["Metrics"]}


class EveryCount(unittest.TestCase):
    def test_every_counter_in_stats_is_exported(self):
        from dataclasses import fields

        from agentcore_session_pool import Stats

        counters = {f.name for f in fields(Stats) if not f.name.startswith("_")}
        counters -= {"wait_s_max"}  # left out on purpose: see the telemetry docstring
        self.assertEqual(counters, set(telemetry._COUNTS))


class EmfLine(unittest.TestCase):
    def reporter(self, pool, **kwargs):
        lines = []
        return EmfReporter(pool, write=lines.append, **kwargs), lines

    def test_a_line_is_a_valid_embedded_metric_document(self):
        pool, clock = pool_for(ARN)
        borrow_and_return(pool, 3)
        reporter, lines = self.reporter(pool)

        self.assertTrue(reporter.emit())

        doc = json.loads(lines[0])
        self.assertEqual(set(doc["_aws"]), {"Timestamp", "CloudWatchMetrics"})
        self.assertEqual(doc["_aws"]["Timestamp"], int(clock() * 1000))
        (directive,) = doc["_aws"]["CloudWatchMetrics"]
        self.assertEqual(set(directive), {"Namespace", "Dimensions", "Metrics"})
        self.assertEqual(directive["Namespace"], "AgentCoreSessionPool")
        names = [m["Name"] for m in directive["Metrics"]]
        self.assertEqual(len(names), len(set(names)))
        self.assertEqual(len(names), 30)  # at most 100, or CloudWatch extracts none
        for metric in directive["Metrics"]:
            self.assertIn(metric["Unit"], CLOUDWATCH_UNITS, metric)
            value = doc[metric["Name"]]
            self.assertIsInstance(value, (int, float), metric)
            self.assertNotIsInstance(value, bool, metric)
        for dimension_set in directive["Dimensions"]:
            for key in dimension_set:
                self.assertIsInstance(doc[key], str, key)
        self.assertNotIn("\n", lines[0])

    def test_a_busy_store_has_a_count_of_its_own(self):
        pool, _, _ = make()
        pool.stats.inc("store_busy", 3)
        reporter, lines = self.reporter(pool)

        reporter.emit()

        doc = json.loads(lines[0])
        self.assertEqual((doc["StoreBusy"], doc["StoreErrors"]), (3, 0))

    def test_units(self):
        pool, _, _ = make()
        reporter, lines = self.reporter(pool)

        reporter.emit()

        units = metrics_of(json.loads(lines[0]))
        self.assertEqual(units["WaitTime"], "Seconds")
        self.assertEqual(units["Saturation"], "None")  # a fraction, not a percentage
        others = {
            name: unit for name, unit in units.items() if name not in ("WaitTime", "Saturation")
        }
        self.assertEqual(set(others.values()), {"Count"})

    def test_the_runtime_is_the_default_dimension_without_the_account(self):
        pool, _ = pool_for(ARN)
        reporter, lines = self.reporter(pool)

        reporter.emit()

        doc = json.loads(lines[0])
        self.assertEqual(doc["_aws"]["CloudWatchMetrics"][0]["Dimensions"], [["Runtime"]])
        self.assertEqual(doc["Runtime"], "my_agent-AbCdEf1234")
        self.assertNotIn("123456789012", lines[0])

    def test_no_arn_means_no_dimension(self):
        pool, _, _ = make()
        reporter, lines = self.reporter(pool)

        reporter.emit()

        self.assertEqual(json.loads(lines[0])["_aws"]["CloudWatchMetrics"][0]["Dimensions"], [[]])

    def test_given_dimensions_and_namespace_replace_the_defaults(self):
        pool, _ = pool_for(ARN)
        reporter, lines = self.reporter(
            pool, namespace="Shop/Agents", dimensions={"Service": "chat", "Stage": "prod"}
        )

        reporter.emit()

        doc = json.loads(lines[0])
        directive = doc["_aws"]["CloudWatchMetrics"][0]
        self.assertEqual(directive["Namespace"], "Shop/Agents")
        self.assertEqual(directive["Dimensions"], [["Service", "Stage"]])
        self.assertEqual((doc["Service"], doc["Stage"]), ("chat", "prod"))
        self.assertNotIn("Runtime", doc)

    def test_counts_are_the_change_since_the_previous_line(self):
        pool, _, _ = make()
        reporter, lines = self.reporter(pool)

        borrow_and_return(pool, 3)  # 1 new session, then 2 reuses
        reporter.emit()
        borrow_and_return(pool, 4)  # 4 more reuses
        reporter.emit()
        reporter.emit()  # nothing happened in between

        first, second, third = (json.loads(line) for line in lines)
        self.assertEqual((first["Created"], first["Reused"]), (1, 2))
        self.assertEqual((second["Created"], second["Reused"]), (0, 4))
        self.assertEqual((third["Created"], third["Reused"]), (0, 0))  # zeros are still sent

    def test_session_counts_are_what_they_are_now(self):
        pool, _, _ = make(capacity=5)
        held = [pool.acquire(), pool.acquire()]
        pool.release(pool.acquire())
        reporter, lines = self.reporter(pool)

        reporter.emit()
        pool.release(held.pop())
        reporter.emit()

        first, second = (json.loads(line) for line in lines)
        self.assertEqual((first["Leased"], first["Free"], first["Capacity"]), (2, 1, 5))
        self.assertEqual((second["Leased"], second["Free"]), (1, 2))
        self.assertEqual((first["Draining"], first["Stopping"], first["Waiting"]), (0, 0, 0))
        self.assertAlmostEqual(first["Saturation"], 0.4)

    def test_waiting_time_is_sent_in_seconds(self):
        pool, _, _ = make()
        pool.stats.waited(0.25)
        pool.stats.waited(0.5)
        reporter, lines = self.reporter(pool)

        reporter.emit()

        doc = json.loads(lines[0])
        self.assertEqual(doc["Waits"], 2)
        self.assertAlmostEqual(doc["WaitTime"], 0.75)

    def test_a_store_that_cannot_be_read_costs_only_what_the_store_holds(self):
        for error in (StoreUnavailable("redis is down"), TimeoutError("no answer")):
            with self.subTest(error=type(error).__name__):
                store = NoSnapshot(error)
                pool, _, _ = make(store=store, capacity=4)
                borrow_and_return(pool, 2)
                store.down = True
                reporter, lines = self.reporter(pool)

                # An outage is logged by the pool, any other error by the reporter.
                with self.assertLogs("agentcore_session_pool", level="WARNING"):
                    self.assertTrue(reporter.emit())

                doc = json.loads(lines[0])
                names = metrics_of(doc)
                self.assertEqual(doc["Reused"], 1)
                self.assertEqual((doc["Capacity"], doc["Waiting"]), (4, 0))
                for gone in ("Free", "Leased", "Draining", "Stopping", "Saturation"):
                    self.assertNotIn(gone, names)
                    self.assertNotIn(gone, doc)

    def test_names_and_values_at_cloudwatchs_limits_are_accepted(self):
        pool, _, _ = make()
        for dimensions in (
            {f"D{i}": "x" for i in range(30)},
            {"S" * 250: "x"},
            {"Service": "v" * 1024},
            {" Service": "chat x"},
        ):
            with self.subTest(dimensions=list(dimensions)[:1]):
                EmfReporter(pool, dimensions=dimensions)
        EmfReporter(pool, namespace="N" * 255)

    def test_what_cloudwatch_would_drop_is_refused_here(self):
        pool, _, _ = make()
        bad = [
            {"Service": ""},
            {"Service": "客服"},  # not printable ASCII
            {"Service": "v" * 1025},
            {"Service": 3},
            {"": "chat"},
            {"S" * 251: "x"},
            {":Service": "chat"},
            {f"D{i}": "x" for i in range(31)},
            {"Leased": "x"},  # would overwrite the metric of that name
            {"_aws": "x"},  # would overwrite the line's metadata
        ]
        for dimensions in bad:
            with self.subTest(dimensions=list(dimensions)[:1]), self.assertRaises(ValueError):
                EmfReporter(pool, dimensions=dimensions)
        for namespace in ("", "   ", "代理", "N" * 256, ":Agents", "AWS/Agents"):
            with self.subTest(namespace=namespace), self.assertRaises(ValueError):
                EmfReporter(pool, namespace=namespace)

    def test_namespaces_use_only_the_characters_cloudwatch_allows(self):
        pool, _, _ = make()
        EmfReporter(pool, namespace="My.App/agents-1_#: x", write=lambda line: None)
        for namespace in ("Shop!Agents", "a+b", "agents@prod", "   "):
            with self.subTest(namespace=namespace), self.assertRaises(ValueError):
                EmfReporter(pool, namespace=namespace)

    def test_callers_waiting_are_sent(self):
        pool, _, _ = make()
        lines = []
        with mock.patch.object(type(pool), "waiting", new_callable=mock.PropertyMock) as waiting:
            waiting.return_value = 2
            EmfReporter(pool, write=lines.append).emit()
        self.assertEqual(json.loads(lines[0])["Waiting"], 2)

    def test_a_second_reporter_for_one_pool_is_warned_about(self):
        # Each reporter counts from zero: two of them, or a new one per Lambda invocation,
        # would send the same counts again.
        pool, _, _ = make()
        first = EmfReporter(pool, write=lambda line: None)
        with self.assertLogs("agentcore_session_pool.telemetry", level="WARNING") as logs:
            EmfReporter(pool, write=lambda line: None)
        self.assertIn("already has a reporter", logs.output[0])
        other, _, _ = make()
        with self.assertNoLogs("agentcore_session_pool.telemetry", level="WARNING"):
            EmfReporter(other, write=lambda line: None)
        self.assertIsNotNone(first)


class EmfFailures(unittest.TestCase):
    def test_a_write_that_fails_is_logged_and_its_counts_go_out_later(self):
        pool, _, _ = make()
        lines, failures = [], iter([BrokenPipeError("stdout is closed")])

        def write(line):
            for error in failures:
                raise error
            lines.append(line)

        borrow_and_return(pool, 3)
        reporter = EmfReporter(pool, write=write)
        with self.assertLogs("agentcore_session_pool.telemetry", level="ERROR"):
            self.assertFalse(reporter.emit())  # does not raise
        self.assertTrue(reporter.emit())

        self.assertEqual(json.loads(lines[0])["Reused"], 2)

    def test_emits_at_the_same_time_count_everything_once(self):
        pool, _, _ = make(capacity=8)
        lines, lock = [], threading.Lock()

        def write(line):
            time.sleep(0.0005)  # widen the gap between writing and remembering
            with lock:
                lines.append(line)

        reporter = EmfReporter(pool, write=write)

        def borrow():
            borrow_and_return(pool, 200)

        def emit():
            for _ in range(50):
                reporter.emit()

        threads = [threading.Thread(target=f) for f in (borrow, borrow, emit, emit, emit)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        reporter.emit()

        docs = [json.loads(line) for line in lines]
        self.assertEqual(sum(d["Created"] + d["Reused"] for d in docs), 400)
        self.assertTrue(all(d["Reused"] >= 0 for d in docs))

    def test_an_emit_that_cannot_get_in_gives_up_instead_of_hanging(self):
        # e.g. a signal handler that emits while the interrupted thread is inside emit()
        pool, _, _ = make()
        reporter = EmfReporter(pool, write=lambda line: None)
        with mock.patch("agentcore_session_pool.telemetry._LOCK_WAIT_S", 0.05):
            reporter._lock.acquire()
            try:
                self.assertFalse(reporter.emit())
            finally:
                reporter._lock.release()
        self.assertTrue(reporter.emit())

    def test_the_default_write_flushes_stdout(self):
        code = (
            "import sys, time\n"
            "sys.path.insert(0, 'tests')\n"
            "from support import make\n"
            "from agentcore_session_pool.telemetry import EmfReporter\n"
            "EmfReporter(make()[0]).emit()\n"
            "time.sleep(60)\n"  # still running: only a flushed line has reached the pipe
        )
        child = subprocess.Popen(
            [sys.executable, "-c", code],
            stdout=subprocess.PIPE,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )
        try:
            ready, _, _ = select.select([child.stdout], [], [], 20)
            line = child.stdout.readline() if ready else b""
        finally:
            child.kill()
            child.wait()
            child.stdout.close()
        self.assertIn(b'"CloudWatchMetrics"', line)


class EmfThread(unittest.TestCase):
    def test_stop_writes_the_last_line_and_ends_the_thread(self):
        pool, _, _ = make()
        lines, wrote_two = [], threading.Event()

        def write(line):
            lines.append(line)
            if len(lines) == 2:
                wrote_two.set()

        reporter = EmfReporter(pool, write=write).start(every_s=0.01)
        self.assertTrue(wrote_two.wait(5))
        thread = reporter._thread
        borrow_and_return(pool)  # happens just before shutdown

        self.assertTrue(reporter.stop())

        self.assertFalse(thread.is_alive())
        self.assertEqual(sum(json.loads(line)["Created"] for line in lines), 1)
        self.assertTrue(reporter.stop())  # a second stop is harmless

    def test_the_last_line_is_written_when_the_program_ends(self):
        code = (
            "import sys\n"
            "sys.path.insert(0, 'tests')\n"
            "from support import make\n"
            "from agentcore_session_pool.telemetry import EmfReporter\n"
            "pool = make()[0]\n"
            "EmfReporter(pool).start(every_s=3600)\n"
            "pool.release(pool.acquire())\n"  # then exit without stopping it
        )
        done = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            timeout=60,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        (line,) = done.stdout.decode().splitlines()
        self.assertEqual(json.loads(line)["Created"], 1)

    def test_start_checks_its_interval_and_runs_once(self):
        pool, _, _ = make()
        reporter = EmfReporter(pool, write=lambda line: None)
        for every_s in (0, -1):
            with self.subTest(every_s=every_s), self.assertRaises(ValueError):
                reporter.start(every_s=every_s)
        reporter.start(every_s=60)
        try:
            with self.assertRaises(RuntimeError):
                reporter.start(every_s=60)
        finally:
            self.assertTrue(reporter.stop())

    def test_stop_called_by_the_write_itself_sends_each_count_once(self):
        pool, _, _ = make()
        borrow_and_return(pool)
        lines = []

        def write(line):
            lines.append(line)
            reporter.stop()  # e.g. a handler that shuts down on the first line

        reporter = EmfReporter(pool, write=write)
        with mock.patch.object(telemetry._log, "exception") as failed:
            thread = reporter.start(every_s=0.01)._thread
            thread.join(5)
        self.assertFalse(thread.is_alive())
        failed.assert_not_called()
        self.assertEqual(sum(json.loads(line)["Created"] for line in lines), 1)

    def test_a_second_stop_does_not_return_before_the_last_line_is_written(self):
        pool, _, _ = make()
        lines, writing_last, gate = [], threading.Event(), threading.Event()

        def write(line):
            if reporter._stop.is_set():
                writing_last.set()
                gate.wait(5)
            lines.append(line)

        reporter = EmfReporter(pool, write=write).start(every_s=3600)
        first = threading.Thread(target=reporter.stop)
        first.start()
        self.assertTrue(writing_last.wait(5))

        self.assertFalse(reporter.stop(timeout=0.1))  # the last line is still on its way

        gate.set()
        first.join(5)
        self.assertEqual(len(lines), 1)
        self.assertTrue(reporter.stop())

    def test_a_stopped_reporter_can_be_started_again(self):
        pool, _, _ = make()
        lines = []
        reporter = EmfReporter(pool, write=lines.append)
        reporter.start(every_s=3600)
        self.assertTrue(reporter.stop())
        borrow_and_return(pool)
        reporter.start(every_s=3600)
        self.assertTrue(reporter.stop())
        self.assertEqual([json.loads(line)["Created"] for line in lines], [0, 1])


@unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
class EmfForkedChild(unittest.TestCase):
    def fork(self, child):
        """Runs child() in a forked process; its return value is the test's verdict."""
        pid = os.fork()
        if pid == 0:
            ok = False
            try:
                ok = child()
            finally:
                os._exit(0 if ok else 1)
        _, status = os.waitpid(pid, 0)
        return os.waitstatus_to_exitcode(status)

    def test_a_child_sends_its_own_counts(self):
        pool, _, _ = make()
        lines = []
        reporter = EmfReporter(pool, write=lines.append)
        borrow_and_return(pool, 6)  # the parent: 1 new, 5 reused
        reporter.emit()

        def child():
            borrow_and_return(pool, 7)  # the child's pool starts empty: 1 new, 6 reused
            reporter.emit()
            doc = json.loads(lines[-1])
            return (doc["Created"], doc["Reused"]) == (1, 6)

        self.assertEqual(self.fork(child), 0)

    def test_a_child_is_not_locked_out_by_an_emit_under_way_at_the_fork(self):
        pool, _, _ = make()
        reporter = EmfReporter(pool, write=lambda line: None)
        reporter._lock.acquire()  # as if another thread were inside emit() at the fork
        try:
            self.assertEqual(self.fork(reporter.emit), 0)
        finally:
            reporter._lock.release()


@unittest.skipUnless(MeterProvider, "the opentelemetry-sdk package is not installed")
class OpenTelemetry(unittest.TestCase):
    def setUp(self):
        self.reader = InMemoryMetricReader()
        self.meter = MeterProvider(metric_readers=[self.reader]).get_meter("test")

    def collect(self):
        points = {}
        data = self.reader.get_metrics_data()
        for resource in data.resource_metrics if data else []:
            for scope in resource.scope_metrics:
                for metric in scope.metrics:
                    for point in metric.data.data_points:
                        key = (metric.name, tuple(sorted(point.attributes.items())))
                        points[key] = (point.value, metric)
        return points

    def test_counts_are_running_totals(self):
        pool, _, _ = make()
        instrument_opentelemetry(pool, meter=self.meter)

        borrow_and_return(pool, 3)
        first = self.collect()
        borrow_and_return(pool, 4)
        second = self.collect()

        value, metric = first[("agentcore.session_pool.reused", ())]
        self.assertEqual(value, 2)
        self.assertTrue(metric.data.is_monotonic)
        self.assertEqual(second[("agentcore.session_pool.reused", ())][0], 6)
        self.assertEqual(second[("agentcore.session_pool.created", ())][0], 1)

    def test_a_busy_store_has_a_count_of_its_own(self):
        pool, _, _ = make()
        pool.stats.inc("store_busy", 2)
        instrument_opentelemetry(pool, meter=self.meter)

        points = self.collect()

        self.assertEqual(points[("agentcore.session_pool.store_busy", ())][0], 2)
        self.assertEqual(points[("agentcore.session_pool.store_errors", ())][0], 0)

    def test_waiting_time_is_in_seconds(self):
        pool, _, _ = make()
        pool.stats.waited(0.25)
        instrument_opentelemetry(pool, meter=self.meter)

        value, metric = self.collect()[("agentcore.session_pool.wait_time", ())]

        self.assertAlmostEqual(value, 0.25)
        self.assertEqual(metric.unit, "s")

    def test_sessions_are_counted_by_state_and_can_go_down(self):
        pool, _, _ = make(capacity=5)
        held = [pool.acquire(), pool.acquire()]
        pool.release(pool.acquire())
        instrument_opentelemetry(pool, meter=self.meter)

        points = self.collect()

        def sessions(state):
            return points[(SESSIONS, ((STATE, state),))]

        self.assertEqual((sessions("leased")[0], sessions("free")[0]), (2, 1))
        self.assertEqual((sessions("draining")[0], sessions("stopping")[0]), (0, 0))
        self.assertFalse(sessions("leased")[1].data.is_monotonic)
        self.assertEqual(points[("agentcore.session_pool.session.max", ())][0], 5)
        self.assertEqual(points[("agentcore.session_pool.session.pending_requests", ())][0], 0)
        self.assertEqual(len(held), 2)

    def test_two_pools_on_one_meter_are_both_reported(self):
        chat, _, _ = make()
        search, _, _ = make()
        instrument_opentelemetry(chat, meter=self.meter, attributes={"pool": "chat"})
        instrument_opentelemetry(search, meter=self.meter, attributes={"pool": "search"})
        borrow_and_return(chat, 3)
        borrow_and_return(search, 5)

        points = self.collect()

        self.assertEqual(points[("agentcore.session_pool.reused", (("pool", "chat"),))][0], 2)
        self.assertEqual(points[("agentcore.session_pool.reused", (("pool", "search"),))][0], 4)

    def test_two_pools_that_could_not_be_told_apart_are_refused(self):
        chat, _, _ = make()
        search, _, _ = make()
        instrument_opentelemetry(chat, meter=self.meter)
        with self.assertRaisesRegex(ValueError, "same attributes"):
            instrument_opentelemetry(search, meter=self.meter)
        with self.assertRaisesRegex(ValueError, "already instrumented"):
            instrument_opentelemetry(chat, meter=self.meter, attributes={"pool": "chat"})

    def test_instrumenting_the_same_pool_again_changes_nothing(self):
        pool, _, _ = make()
        instrument_opentelemetry(pool, meter=self.meter)
        instrument_opentelemetry(pool, meter=self.meter)
        borrow_and_return(pool, 3)

        self.assertEqual(self.collect()[("agentcore.session_pool.reused", ())][0], 2)

    def test_given_attributes_are_on_every_point_and_each_point_has_its_own(self):
        pool, _, _ = make()
        instrument_opentelemetry(pool, meter=self.meter, attributes={"service": "chat"})

        points = self.collect()

        self.assertTrue(points)
        for _, attributes in points:
            self.assertIn(("service", "chat"), attributes)
        dicts = [
            point.attributes
            for resource in self.reader.get_metrics_data().resource_metrics
            for scope in resource.scope_metrics
            for metric in scope.metrics
            for point in metric.data.data_points
        ]
        self.assertEqual(len({id(d) for d in dicts}), len(dicts))

    def test_one_collection_reads_each_store_once(self):
        class Counting(MemoryStore):
            reads = 0

            def state(self, idle_cutoff, age_cutoff):
                Counting.reads += 1
                return super().state(idle_cutoff, age_cutoff)

        pool, _, _ = make(store=Counting())
        instrument_opentelemetry(pool, meter=self.meter)
        Counting.reads = 0

        self.collect()

        self.assertEqual(Counting.reads, 1)

    def test_a_store_that_cannot_be_read_costs_only_that_pools_session_counts(self):
        store = NoSnapshot(TimeoutError("no answer"))
        down, _, _ = make(store=store)
        up, _, _ = make(capacity=4)
        borrow_and_return(down, 2)
        borrow_and_return(up)
        instrument_opentelemetry(down, meter=self.meter, attributes={"pool": "down"})
        instrument_opentelemetry(up, meter=self.meter, attributes={"pool": "up"})
        store.down = True

        with self.assertLogs("agentcore_session_pool.telemetry", level="WARNING"):
            points = self.collect()

        self.assertEqual(points[("agentcore.session_pool.reused", (("pool", "down"),))][0], 1)
        sessions = {attrs for name, attrs in points if name == SESSIONS}
        self.assertEqual({dict(a)["pool"] for a in sessions}, {"up"})

    def test_a_pool_that_is_gone_is_no_longer_reported_or_kept(self):
        import gc
        import weakref

        pool, _, _ = make()
        instrument_opentelemetry(pool, meter=self.meter, attributes={"pool": "short-lived"})
        ref = weakref.ref(pool)
        del pool
        gc.collect()

        self.assertIsNone(ref())
        self.assertFalse(self.collect())

    def test_callers_waiting_are_reported(self):
        pool, _, _ = make()
        instrument_opentelemetry(pool, meter=self.meter)
        with mock.patch.object(type(pool), "waiting", new_callable=mock.PropertyMock) as waiting:
            waiting.return_value = 3
            points = self.collect()
        self.assertEqual(points[("agentcore.session_pool.session.pending_requests", ())][0], 3)

    def test_the_state_attribute_cannot_be_given(self):
        pool, _, _ = make()
        with self.assertRaisesRegex(ValueError, STATE):
            instrument_opentelemetry(pool, meter=self.meter, attributes={STATE: "x"})
        # a plain "state" is the caller's own and does not clash
        instrument_opentelemetry(pool, meter=self.meter, attributes={"state": "x"})
        self.assertIn((SESSIONS, ((STATE, "free"), ("state", "x"))), self.collect())

    def test_a_pool_that_replaces_one_that_is_gone_carries_on_its_counts(self):
        # Counters only go up: a new pool under the same attributes (e.g. after a
        # reconfigure) continues from where the old one stopped instead of dropping to 0.
        import gc

        old, _, _ = make()
        instrument_opentelemetry(old, meter=self.meter, attributes={"pool": "chat"})
        borrow_and_return(old, 3)
        key = ("agentcore.session_pool.reused", (("pool", "chat"),))
        self.assertEqual(self.collect()[key][0], 2)
        del old
        gc.collect()

        new, _, _ = make()
        instrument_opentelemetry(new, meter=self.meter, attributes={"pool": "chat"})
        borrow_and_return(new, 2)

        self.assertEqual(self.collect()[key][0], 3)

    @unittest.skipUnless(hasattr(os, "fork"), "needs os.fork")
    def test_a_child_is_not_locked_out_by_a_collection_under_way_at_the_fork(self):
        pool, _, _ = make()
        instrument_opentelemetry(pool, meter=self.meter)
        (_, instruments) = telemetry._instruments[id(self.meter)]
        with telemetry._instruments_lock, instruments._lock:  # held at the fork
            pid = os.fork()
            if pid == 0:
                try:
                    other, _, _ = make()
                    instrument_opentelemetry(other, meter=self.meter, attributes={"p": "2"})
                finally:
                    os._exit(0)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            done, status = os.waitpid(pid, os.WNOHANG)
            if done:
                break
            time.sleep(0.05)
        else:
            os.kill(pid, 9)
            os.waitpid(pid, 0)
            self.fail("the child hung on a lock held at the fork")
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)

    def test_without_a_meter_the_package_asks_for_one_named_after_itself(self):
        from opentelemetry import metrics

        from agentcore_session_pool import __version__, telemetry

        with (
            mock.patch.object(telemetry, "_default_meter", None),
            mock.patch.object(metrics, "get_meter", return_value=self.meter) as get_meter,
        ):
            first, _, _ = make()
            second, _, _ = make()
            instrument_opentelemetry(first, attributes={"pool": "1"})
            instrument_opentelemetry(second, attributes={"pool": "2"})

        get_meter.assert_called_once_with("agentcore_session_pool", __version__)


class WithoutOpenTelemetry(unittest.TestCase):
    def test_the_missing_extra_is_named(self):
        pool, _, _ = make()
        with (
            mock.patch.dict(sys.modules, {"opentelemetry": None}),
            self.assertRaisesRegex(ImportError, r"agentcore-session-pool\[otel\]"),
        ):
            instrument_opentelemetry(pool)

    def test_the_module_imports_without_it(self):
        code = (
            "import sys\n"
            "sys.modules['opentelemetry'] = None\n"  # as if it were not installed
            "import agentcore_session_pool.telemetry\n"
        )
        done = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stderr)


if __name__ == "__main__":
    unittest.main()
