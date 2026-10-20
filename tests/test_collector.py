import asyncio
import collections
import math
import time
import unittest

from _support import (
    collect, collector_async2, make_collector, module_up, statuses, stub_collection,
)


async def ok():
    return True


def slow(seconds):
    async def run():
        await asyncio.sleep(seconds)
        return True
    return run


async def fail():
    raise ValueError("module failure")


class ScrapeDeadlineTest(unittest.TestCase):
    def test_slow_module_is_cancelled_and_reported_as_timeout(self):
        c = make_collector({"fast": {"base_path": "/a"}, "slow": {"base_path": "/b"}},
                           scrape_timeout_seconds=1)
        stub_collection(c, {"fast": ok, "slow": slow(30)})
        started = time.monotonic()
        health, up = collect(c)
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(module_up(up), {"fast": 1, "slow": 0})
        self.assertEqual(statuses(health), [("slow", "timeout")])
        self.assertEqual(c._scrape_up, 0)

    def test_module_timeout_extends_only_its_scrape(self):
        metrics = {"fast": {"base_path": "/a"},
                   "long": {"base_path": "/b", "scrape_timeout_seconds": 3}}
        c = make_collector(metrics, scrape_timeout_seconds=1)
        stub_collection(c, {"fast": ok, "long": slow(1.5)})
        health, up = collect(c)
        self.assertEqual(module_up(up), {"fast": 1, "long": 1})
        self.assertEqual(statuses(health), [])

        c = make_collector(metrics, module="fast", scrape_timeout_seconds=1)
        self.assertEqual(c._effective_scrape_timeout(), 1)

    def test_login_that_hangs_is_bounded(self):
        c = make_collector({"a": {"base_path": "/a"}}, scrape_timeout_seconds=1)
        stub_collection(c, {"a": ok}, login_delay=30)
        started = time.monotonic()
        _, up = collect(c)
        self.assertLess(time.monotonic() - started, 5)
        self.assertEqual(module_up(up), {"a": 0})

    def test_module_exception_is_collection_error(self):
        c = make_collector({"a": {"base_path": "/a"}, "bad": {"base_path": "/b"}})
        stub_collection(c, {"a": ok, "bad": fail})
        health, up = collect(c)
        self.assertEqual(module_up(up), {"a": 1, "bad": 0})
        self.assertEqual(statuses(health), [("bad", "collection_error")])

    def test_all_modules_ok(self):
        c = make_collector({"a": {"base_path": "/a"}, "b": {"base_path": "/b"}})
        stub_collection(c, {"a": ok, "b": ok})
        health, up = collect(c)
        self.assertEqual(module_up(up), {"a": 1, "b": 1})
        self.assertEqual(statuses(health), [])
        self.assertEqual(c._scrape_up, 1)


class ModuleUpCoverageTest(unittest.TestCase):
    def test_unknown_module_name_is_reported(self):
        c = make_collector({"thermal": {"base_path": "/t"}}, module="thermal,fanz")
        stub_collection(c, {"thermal": ok})
        health, up = collect(c)
        self.assertEqual(module_up(up), {"thermal": 1, "fanz": 0})
        self.assertIn(("fanz", "unknown_module"), statuses(health))
        self.assertEqual(c._scrape_up, 0)

    def test_exception_while_reporting_still_reports_each_module_once(self):
        metrics = {name: {"base_path": "/" + name} for name in ("thermal", "fans", "power")}
        c = make_collector(metrics, module="thermal,fans,power")
        stub_collection(c, {name: ok for name in metrics})
        original = c._base_labels
        raised = []

        def flaky(**labels):
            if labels.get("module") == "fans" and "status" not in labels and not raised:
                raised.append(True)
                raise RuntimeError("failure while reporting")
            return original(**labels)

        c._base_labels = flaky
        _, up = collect(c)
        names = [s.labels["module"] for s in up if s.name == "redfish_module_up"]
        self.assertEqual(sorted(names), ["fans", "power", "thermal"])
        self.assertEqual(module_up(up)["fans"], 0)


class ParsingTest(unittest.TestCase):
    def setUp(self):
        self.c = make_collector({})

    def test_power_state_mapping(self):
        mapped = {v: self.c._map_status(v) for v in ("On", "Off", "PoweringOn", "PoweringOff")}
        self.assertEqual(mapped, {"On": 0, "Off": 6, "PoweringOn": 2, "PoweringOff": 2})
        self.assertEqual(self.c._map_status("OK"), 0)
        self.assertEqual(self.c._map_status("Critical"), 1)
        self.assertEqual(self.c._map_status("SomethingNew"), 500)

    def test_duration_values(self):
        expected = {"PT0S": 0.0, "PT5.5S": 5.5, "PT1M30S": 90.0, "P1DT2H": 93600.0,
                    "P1D": 86400.0, "12.5": 12.5}
        for raw, seconds in expected.items():
            self.assertEqual(self.c._parse_duration_seconds(raw), seconds, raw)
        for raw in ("P", "PT", "P1DT", "P1W", "P1Y", "-PT5S", "PTS", "", "None"):
            self.assertTrue(math.isnan(self.c._parse_duration_seconds(raw)), raw)

    def test_boolean_values(self):
        for raw, value in (("True", 1.0), ("False", 0.0), ("true", 1.0), (" FALSE ", 0.0)):
            self.assertEqual(self.c._parse_boolean(raw), value, raw)
        for raw in ("None", "", "1", "yes", "Unknown"):
            self.assertTrue(math.isnan(self.c._parse_boolean(raw)), raw)

    def _samples(self, collector, fn):
        collector._metrics = collector_async2.GaugeMetricFamily("health", "", labels={})
        collector._module_sample_counts = collections.Counter()
        fn()
        return collector._metrics.samples

    def test_boolean_type_in_module(self):
        group = {"metrics": {"values": [
            {"name": "Failed", "path": ["Oem", "Nvidia", "RowRemappingFailed"], "type": "boolean"},
            {"name": "Pending", "path": ["Oem", "Nvidia", "RowRemappingPending"], "type": "boolean"},
            {"name": "Missing", "path": ["Oem", "Nvidia", "NotThere"], "type": "boolean"},
        ]}}
        data = {"Oem": {"Nvidia": {"RowRemappingFailed": False, "RowRemappingPending": True}}}
        samples = self._samples(self.c, lambda: self.c._process_metric_data("m", group, data))
        self.assertEqual({s.labels["metric"]: s.value for s in samples},
                         {"Failed": 0.0, "Pending": 1.0})
        self.assertFalse(any(k.startswith("raw_") for s in samples for k in s.labels))

    def test_boolean_names_in_metric_report(self):
        group = {"metric_names": ["SRAMECCErrorThresholdExceeded"],
                 "metric_boolean_names": ["SRAMECCErrorThresholdExceeded"],
                 "metric_label_extractors": {"GPU_ID": r"GPU_SXM_(\d+)"}}
        prop = "/redfish/v1/Systems/HGX_Baseboard_0/Processors/GPU_SXM_{}/ProcessorMetrics#/Oem/Nvidia/SRAMECCErrorThresholdExceeded"

        def run():
            for gpu, raw in ((1, "false"), (2, True), (3, "bogus")):
                self.c._process_metric_report_item("r", group, {"MetricProperty": prop.format(gpu), "MetricValue": raw})
        samples = self._samples(self.c, run)
        self.assertEqual({s.labels["GPU_ID"]: s.value for s in samples}, {"1": 0.0, "2": 1.0})

    def test_metric_mode_default_and_precedence(self):
        self.assertEqual(make_collector({})._metric_mode, "stable")
        self.assertEqual(make_collector({}, metric_mode="legacy")._metric_mode, "legacy")
        c = collector_async2.AsyncRedfishMetricsCollector(
            module="all", host="h", config={"auth": {}, "metrics": {}, "metric_mode": "legacy"},
            metric_mode="stable",
        )
        self.assertEqual(c._metric_mode, "stable")


class EventSelectionTest(unittest.TestCase):
    def test_latest_entries_use_parsed_time_across_utc_offsets(self):
        members = [
            {"Id": "old", "Created": "2026-10-12T20:00:00Z"},
            {"Id": "kst-2300z", "Created": "2026-10-13T08:00:00+09:00"},
            {"Id": "newest", "Created": "2026-10-12T23:30:00Z"},
            {"Id": "bad", "Created": "not-a-date"},
        ]
        group = {"base_path": "/log", "iterate": "Members", "use_embedded_data": True,
                 "max_entries": 2}
        c = make_collector({"ev": group})
        picked = []

        async def get(path):
            return {"Members": members}

        c._get_redfish_data = get
        c._process_metric_data = lambda name, cfg, member: picked.append(member["Id"])
        c._module_sample_counts = {"ev": 0}
        asyncio.run(c._collect_metric_group("ev", group))
        self.assertEqual(sorted(picked), ["kst-2300z", "newest"])


class RequestCountTest(unittest.TestCase):
    PSU = "/redfish/v1/Chassis/1/PowerSubsystem/PowerSupplies"

    def _run(self, modules):
        summary = {"base_path": self.PSU, "collection_count_only": True}
        detail = {"base_path": self.PSU, "iterate": "Members", "prefer_expanded_members": True,
                  "metrics": {"values": [{"name": "Status_Health", "path": ["Status", "Health"]}]}}
        c = make_collector({"summary": summary, "detail": detail}, module=modules)
        calls = []
        members = [{"@odata.id": f"{self.PSU}/{i}"} for i in range(6)]

        async def fetch(path):
            calls.append(path)
            if path.endswith("$expand=."):
                return {"Members": [dict(m, Status={"Health": "OK"}) for m in members]}
            return {"Members": members}

        async def login():
            return True

        c._fetch_redfish_data = fetch
        c.redfish_login = login
        health, _ = collect(c)
        count = [s.value for s in health if s.labels.get("metric") == "MemberCount"]
        return calls, count

    def test_count_only_module_reuses_expanded_collection(self):
        calls, count = self._run("summary,detail")
        self.assertEqual(calls, [self.PSU + "?$expand=."])
        self.assertEqual(count, [6])

    def test_count_only_module_alone_uses_plain_collection(self):
        calls, count = self._run("summary")
        self.assertEqual(calls, [self.PSU])
        self.assertEqual(count, [6])

    def test_partially_expanded_members_fetch_only_the_rest(self):
        base = "/redfish/v1/UpdateService/FirmwareInventory"
        config = {"base_path": base, "iterate": "Members", "prefer_expanded_members": True,
                  "metrics": {"values": [{"name": "Status_Health", "path": ["Status", "Health"]}],
                              "labels": [{"name": "Id", "path": ["Id"]}]}}
        c = make_collector({"firmware": config})
        calls = []

        async def fetch(path):
            calls.append(path)
            if path.endswith("$expand=."):
                return {"Members": [
                    {"@odata.id": f"{base}/A", "Id": "A", "Status": {"Health": "OK"}},
                    {"@odata.id": f"{base}/B"},
                ]}
            return {"@odata.id": path, "Id": path.rsplit("/", 1)[-1], "Status": {"Health": "OK"}}

        async def login():
            return True

        c._fetch_redfish_data = fetch
        c.redfish_login = login
        health, up = collect(c)
        self.assertEqual(calls, [base + "?$expand=.", base + "/B"])
        self.assertEqual(sorted(s.labels["Id"] for s in health if "Id" in s.labels), ["A", "B"])
        self.assertEqual(module_up(up), {"firmware": 1})

    def test_service_root_probe_is_off_by_default(self):
        requested = []

        class FakeClient:
            def __init__(self, **kwargs):
                pass

            async def get(self, path):
                requested.append(path)

                class Response:
                    status_code = 200
                return Response()

            async def aclose(self):
                pass

        original = collector_async2.httpx.AsyncClient
        collector_async2.httpx.AsyncClient = FakeClient
        try:
            for config, expected in (({}, []), ({"probe_service_root": True}, ["/redfish/v1"])):
                requested.clear()
                c = make_collector({}, **config)
                c._metrics = collector_async2.GaugeMetricFamily("health", "", labels={})
                self.assertTrue(asyncio.run(c.redfish_login()))
                self.assertEqual(requested, expected)
        finally:
            collector_async2.httpx.AsyncClient = original


class RecentOnlyEventTest(unittest.TestCase):
    PATH = "/redfish/v1/Systems/1/LogServices/Log1/Entries"

    def _members(self):
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        ages = {"old-2d": timedelta(days=2), "old-2h": timedelta(hours=2),
                "new-30m": timedelta(minutes=30), "new-5m": timedelta(minutes=5)}
        return [{"@odata.id": f"{self.PATH}/{name}", "Id": name, "Severity": "OK",
                 "Created": (now - age).strftime("%Y-%m-%dT%H:%M:%SZ")}
                for name, age in ages.items()]

    def _run(self, recent_only, respond):
        group = {"base_path": self.PATH, "iterate": "Members", "use_embedded_data": True,
                 "max_entries": 10, "sample_timestamp_path": ["Created"],
                 "metrics": {"values": [{"name": "Severity", "path": ["Severity"]}],
                             "labels": [{"name": "Id", "path": ["Id"]}]}}
        if recent_only:
            group["request_recent_only"] = True
        c = make_collector({"ev": group}, event_max_age_seconds=3600)
        calls = []

        async def fetch(path):
            calls.append(path)
            return respond(path, self._members())

        async def login():
            return True

        c._fetch_redfish_data = fetch
        c.redfish_login = login
        health, up = collect(c)
        emitted = sorted(s.labels["Id"] for s in health if "Id" in s.labels)
        return calls, emitted, module_up(up)

    def test_disabled_requests_full_log(self):
        calls, emitted, up = self._run(False, lambda path, members: {"Members": members})
        self.assertEqual(calls, [self.PATH])
        self.assertEqual(emitted, ["new-30m", "new-5m"])

    def test_filter_url_uses_max_age_plus_margin(self):
        from datetime import datetime, timezone
        calls, _, _ = self._run(True, lambda path, members: {"Members": []})
        self.assertEqual(len(calls), 1)
        prefix = self.PATH + "?$filter=Created%20gt%20%27"
        self.assertTrue(calls[0].startswith(prefix), calls[0])
        since = datetime.strptime(calls[0][len(prefix):-3], "%Y-%m-%dT%H:%M:%SZ")
        age = datetime.now(timezone.utc).timestamp() - since.replace(tzinfo=timezone.utc).timestamp()
        self.assertAlmostEqual(age, 3600 + 300, delta=5)

    def test_bmc_that_ignores_filter_gives_same_samples(self):
        calls, emitted, up = self._run(True, lambda path, members: {"Members": members})
        self.assertEqual(len(calls), 1)
        self.assertEqual(emitted, ["new-30m", "new-5m"])
        self.assertEqual(up, {"ev": 1})

    def test_bmc_that_applies_filter_gives_same_samples(self):
        def respond(path, members):
            if "$filter" in path:
                members = [m for m in members if m["Id"].startswith("new")]
            return {"Members": members}
        calls, emitted, _ = self._run(True, respond)
        self.assertEqual(emitted, ["new-30m", "new-5m"])

    def test_filter_error_falls_back_to_full_log(self):
        calls, emitted, up = self._run(
            True, lambda path, members: None if "$filter" in path else {"Members": members})
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1], self.PATH)
        self.assertEqual(emitted, ["new-30m", "new-5m"])
        self.assertEqual(up, {"ev": 1})


class ExcludedEventTest(unittest.TestCase):
    PATH = "/redfish/v1/Managers/1/LogServices/Log1/Entries"

    def _run(self, **exclude):
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        members = []
        # 실제 이벤트 1개 뒤에 로그인 감사 이벤트가 계속 쌓인 로그 (최신이 뒤)
        members.append({"Id": "hotswap", "MessageId": "Event1.0.DeviceRemoved",
                        "Message": "Drive removed", "Severity": "Warning",
                        "Created": (now - timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ")})
        for i in range(6):
            for message_id in ("Event1.0.LoginWeb", "Event1.0.RedfishSessionCreated"):
                members.append({"Id": f"{message_id}-{i}", "MessageId": message_id,
                                "Message": "monitor login", "Severity": "OK",
                                "Created": (now - timedelta(minutes=10 - i)).strftime("%Y-%m-%dT%H:%M:%SZ")})
        group = {"base_path": self.PATH, "iterate": "Members", "use_embedded_data": True,
                 "max_entries": 10, "sample_timestamp_path": ["Created"],
                 "metrics": {"values": [{"name": "Severity", "path": ["Severity"]}],
                             "labels": [{"name": "Id", "path": ["Id"]}]}}
        group.update(exclude)
        c = make_collector({"ev": group}, event_max_age_seconds=3600)

        async def fetch(path):
            return {"Members": members}

        async def login():
            return True

        c._fetch_redfish_data = fetch
        c.redfish_login = login
        health, _ = collect(c)
        return sorted(s.labels["Id"] for s in health if "Id" in s.labels)

    def test_without_rules_login_flood_pushes_real_event_out(self):
        emitted = self._run()
        self.assertEqual(len(emitted), 10)
        self.assertNotIn("hotswap", emitted)

    def test_excluded_message_ids_are_removed_before_max_entries(self):
        emitted = self._run(exclude_message_ids=["Event1.0.LoginWeb",
                                                 "Event1.0.RedfishSessionCreated"])
        self.assertEqual(emitted, ["hotswap"])

    def test_message_pattern(self):
        emitted = self._run(exclude_message_pattern="monitor login")
        self.assertEqual(emitted, ["hotswap"])


class CollectInRunningLoopTest(unittest.TestCase):
    def test_original_error_is_raised_inside_running_loop(self):
        c = make_collector({})

        async def boom():
            raise RuntimeError("collector bug")

        c.collect_async = boom

        async def main():
            with self.assertRaises(RuntimeError) as ctx:
                list(c.collect())
            return str(ctx.exception)

        self.assertEqual(asyncio.run(main()), "collector bug")


if __name__ == "__main__":
    unittest.main()
