"""테스트 공용 도구.

설치된 패키지(httpx, ping3, prometheus_client)가 있으면 그대로 쓰고, 없으면 collector import에
필요한 최소한의 대체 모듈만 등록한다. 테스트는 어떤 경우에도 네트워크에 접속하지 않는다.
"""
import collections
import importlib.util
import os
import sys
import types

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

Sample = collections.namedtuple("Sample", "name labels value timestamp exemplar")


def _install_stub(name, **attrs):
    module = types.ModuleType(name)
    module.__dict__.update(attrs)
    sys.modules[name] = module
    return module


def install_stubs_if_missing():
    if importlib.util.find_spec("httpx") is None:
        class _HttpxError(Exception):
            pass

        _install_stub(
            "httpx",
            TimeoutException=_HttpxError,
            TransportError=_HttpxError,
            Limits=lambda **kwargs: None,
            AsyncClient=object,
        )
    if importlib.util.find_spec("ping3") is None:
        _install_stub("ping3", ping=lambda *args, **kwargs: None)
    if importlib.util.find_spec("prometheus_client") is None:
        class GaugeMetricFamily:
            def __init__(self, name, documentation, labels=None):
                self.name = name
                self.samples = []

            def add_sample(self, name, labels, value, timestamp=None):
                self.samples.append(Sample(name, labels, value, timestamp, None))

        _install_stub("prometheus_client")
        _install_stub(
            "prometheus_client.metrics_core", GaugeMetricFamily=GaugeMetricFamily
        )


install_stubs_if_missing()

import collector_async2  # noqa: E402  (대체 모듈 등록 후 import)

Collector = collector_async2.AsyncRedfishMetricsCollector


def make_collector(metrics, module="all", **config):
    base = {"auth": {"username": "u", "password": "p"}, "suffix": "", "metrics": metrics}
    base.update(config)
    return Collector(module=module, host="gpu001", config=base)


def stub_collection(collector, groups, login=True, login_delay=0.0):
    """로그인과 모듈 수집을 가짜로 바꾼다. groups: {모듈명: 코루틴 함수}"""
    import asyncio

    async def fake_login():
        if login_delay:
            await asyncio.sleep(login_delay)
        return login

    async def fake_group(name, group_config):
        return await groups[name]()

    collector.redfish_login = fake_login
    collector._collect_metric_group = fake_group


def collect(collector):
    """collect()를 실행하고 (health 샘플, module_up 샘플)을 돌려준다."""
    list(collector.collect())
    return collector._metrics.samples, collector._module_metrics.samples


def module_up(samples):
    return {s.labels["module"]: s.value for s in samples if s.name == "redfish_module_up"}


def statuses(samples):
    return sorted(
        (s.labels.get("module"), s.labels["status"])
        for s in samples if "status" in s.labels
    )
