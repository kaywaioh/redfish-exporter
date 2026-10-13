"""FastAPI 경로 테스트. fastapi, PyYAML, httpx(TestClient용)가 설치된 환경에서만 실행된다."""
import importlib
import importlib.util
import logging
import os
import sys
import tempfile
import unittest

import _support  # noqa: F401  (경로 설정과 대체 모듈 등록)

HAS_DEPS = all(
    importlib.util.find_spec(name) is not None
    for name in ("fastapi", "yaml", "httpx", "uvicorn", "anyio")
)

CONFIG = """
listen_port: 9640
gpu:
  auth:
    username: u
    password: p
  suffix: -ipmi
  allowed_targets: '^gpu[0-9]{3}$'
  metrics:
    system:
      base_path: /redfish/v1/Systems/1
open:
  auth:
    username: u
    password: p
  suffix: ''
  metrics: {}
noauth:
  auth:
  metrics: {}
nopass:
  auth:
    username: u
  metrics: {}
"""


@unittest.skipUnless(HAS_DEPS, "fastapi/PyYAML/httpx/uvicorn/anyio 미설치")
class AppTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False)
        cls._tmp.write(CONFIG)
        cls._tmp.close()
        cls._old_config = os.environ.get("REDFISH_CONFIG")
        os.environ["REDFISH_CONFIG"] = cls._tmp.name
        sys.modules.pop("redfish_exporter", None)
        cls.app_module = importlib.import_module("redfish_exporter")

        from fastapi.testclient import TestClient

        cls.client = TestClient(cls.app_module.app)

        class FakeCollector:
            # 실제 BMC에 접속하지 않도록 수집기를 대체한다
            created = []

            def __init__(self, module, host, config, metric_mode=None):
                FakeCollector.created.append((module, host))

            def collect(self):
                return iter(())

        cls.FakeCollector = FakeCollector
        cls._real_collector = cls.app_module.AsyncRedfishMetricsCollector
        cls.app_module.AsyncRedfishMetricsCollector = FakeCollector

    @classmethod
    def tearDownClass(cls):
        cls.app_module.AsyncRedfishMetricsCollector = cls._real_collector
        if cls._old_config is None:
            os.environ.pop("REDFISH_CONFIG", None)
        else:
            os.environ["REDFISH_CONFIG"] = cls._old_config
        os.unlink(cls._tmp.name)

    def setUp(self):
        self.FakeCollector.created.clear()

    def get(self, target, code, path="/metrics/system"):
        return self.client.get(path, params={"target": target, "code": code})

    def test_valid_target_is_collected(self):
        response = self.get("gpu001", "gpu")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.FakeCollector.created, [("system", "gpu001")])

    def test_target_with_url_characters_is_rejected_before_collecting(self):
        for target in ("evil.example/", "evil.example#", "evil.example?x", "u@evil.example",
                       "evil.example:8443", " gpu001", "gpu001\n"):
            with self.subTest(target=target):
                self.assertEqual(self.get(target, "open").status_code, 400)
        self.assertEqual(self.FakeCollector.created, [])

    def test_allowed_targets_pattern_is_enforced(self):
        self.assertEqual(self.get("evil.example", "gpu").status_code, 400)
        self.assertEqual(self.get("gpu0011", "gpu").status_code, 400)
        self.assertEqual(self.get("evil.example", "open").status_code, 200)

    def test_profile_errors(self):
        self.assertEqual(self.get("gpu001", "missing").status_code, 404)
        self.assertEqual(self.get("gpu001", "listen_port").status_code, 404)
        self.assertEqual(self.get("gpu001", "noauth").status_code, 401)
        self.assertEqual(self.get("gpu001", "nopass").status_code, 401)

    def test_single_module_route(self):
        response = self.get("gpu001", "gpu", path="/system")
        self.assertEqual(response.status_code, 200)

    def test_logging_level_comes_from_environment(self):
        root = logging.getLogger()
        previous = (root.level, list(root.handlers), os.environ.get("REDFISH_LOG_LEVEL"))
        try:
            os.environ["REDFISH_LOG_LEVEL"] = "debug"
            self.app_module.configure_logging()
            self.assertEqual(root.level, logging.DEBUG)
            os.environ.pop("REDFISH_LOG_LEVEL")
            self.app_module.configure_logging()
            self.assertEqual(root.level, logging.WARNING)
        finally:
            root.setLevel(previous[0])
            root.handlers[:] = previous[1]
            if previous[2] is not None:
                os.environ["REDFISH_LOG_LEVEL"] = previous[2]


if __name__ == "__main__":
    unittest.main()
