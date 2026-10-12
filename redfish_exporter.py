import argparse
import logging
import os
import re
import socket
import sys
import warnings

import uvicorn
import yaml
import anyio
from fastapi import FastAPI, Response
from prometheus_client.exposition import CONTENT_TYPE_LATEST, generate_latest

from collector_async2 import AsyncRedfishMetricsCollector


CONFIG_FILE = os.environ.get("REDFISH_CONFIG", "config.yml")
config = None

# target은 BMC 인증정보가 전송될 접속 주소가 되므로 호스트명 문자만 허용한다.
# '/', '?', '#', '@', ':' 등이 섞이면 suffix를 우회해 임의 호스트로 접속할 수 있다.
TARGET_PATTERN = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?")


def load_config():
    # 현재 exporter에서 사용할 설정을 읽는다.
    global config
    with open(CONFIG_FILE, "r", encoding="utf-8") as config_file:
        config = yaml.load(config_file.read(), Loader=yaml.FullLoader)

    for code, config_data in config.items():
        if isinstance(config_data, dict) and "auth" in config_data \
                and not config_data.get("allowed_targets"):
            logging.warning(
                "Profile %s has no allowed_targets; any hostname-like target "
                "will receive its credentials", code,
            )
    return config


def is_allowed_target(target: str, config_data: dict) -> bool:
    # 호스트명 형식 검사 후 profile의 allowed_targets 정규식이 있으면 함께 적용한다.
    if not TARGET_PATTERN.fullmatch(target):
        return False
    allowed_targets = config_data.get("allowed_targets")
    if not allowed_targets:
        return True
    return re.fullmatch(allowed_targets, target) is not None


load_config()
app = FastAPI()


@app.on_event("startup")
async def configure_threadpool():
    # 프로세스별 동기 수집 스레드 수를 제한한다.
    limiter = anyio.to_thread.current_default_thread_limiter()
    limiter.total_tokens = max(1, int(config.get("threadpool_tokens", 16)))


def render_metrics(module: str, target: str, code: str, metric_mode: str = ""):
    # 하나 이상의 모듈을 기존 출력 형식으로 수집한다.
    if not config or code not in config:
        return Response(
            content="Authentication credentials get failed",
            status_code=401,
        )

    config_data = config[code]
    auth = config_data.get("auth", {})
    if not auth.get("username") or not auth.get("password"):
        return Response(
            content="Authentication credentials get failed",
            status_code=401,
        )

    if not is_allowed_target(target, config_data):
        return Response(content="Invalid target", status_code=400)

    registry = AsyncRedfishMetricsCollector(
        module=module,
        host=target,
        config=config_data,
        metric_mode=metric_mode or None,
    )

    content = generate_latest(registry).decode("utf-8")
    seen_help = set()
    seen_type = set()
    filtered_lines = []
    for line in content.splitlines(True):
        if line.startswith("# HELP "):
            metric_name = line.split(" ", 3)[2]
            if metric_name in seen_help:
                continue
            seen_help.add(metric_name)
        elif line.startswith("# TYPE "):
            metric_name = line.split(" ", 3)[2]
            if metric_name in seen_type:
                continue
            seen_type.add(metric_name)
        filtered_lines.append(line)

    return Response(
        content="".join(filtered_lines),
        media_type=CONTENT_TYPE_LATEST,
    )


@app.get("/")
def root():
    return {"message": "Hello This is Redfish Exporter"}


@app.get("/metrics/{modules:path}")
def aggregated_metrics(
    modules: str,
    target: str,
    code: str,
    metric_mode: str = "",
):
    # Prometheus 호환 집계 경로
    # 예: /metrics/all
    # 예: /metrics/power_control,thermal,voltages,powersupplies
    return render_metrics(modules, target, code, metric_mode)


@app.get("/{endpoint}")
def metric_router(
    endpoint: str,
    target: str,
    code: str,
    metric_mode: str = "",
):
    # 기존 Telegraf 입력과 호환되는 단일 모듈 경로
    return render_metrics(endpoint, target, code, metric_mode)


def enable_logging(args):
    logger = logging.getLogger()
    if args.debug:
        logger.setLevel(logging.DEBUG)
        loggerlevel = "debug"
    elif args.warning:
        logger.setLevel(logging.WARNING)
        loggerlevel = "warning"
    elif args.error:
        logger.setLevel(logging.ERROR)
        loggerlevel = "error"
    else:
        logger.setLevel(logging.INFO)
        loggerlevel = "info"

    format_str = (
        "%(asctime)-15s %(process)d %(levelname)s "
        "%(filename)s:%(lineno)d %(message)s"
    )
    if args.logging:
        logging.basicConfig(filename=args.logging, format=format_str)
    else:
        logging.basicConfig(stream=sys.stdout, format=format_str)
    return loggerlevel


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("-p", "--port", type=int, required=False)
    parser.add_argument("-d", "--debug", action="store_true", required=False)
    parser.add_argument("-w", "--warning", action="store_true", required=False)
    parser.add_argument("-e", "--error", action="store_true", required=False)
    parser.add_argument("-l", "--logging", required=False)
    args = parser.parse_args()

    warnings.filterwarnings("ignore")
    loggerlevel = enable_logging(args)
    ip = socket.gethostbyname(socket.gethostname())
    logging.info("Listening on IP: %s", ip)

    # 동기 Redfish 수집은 FastAPI 스레드 풀에서 처리하여 프로세스 메모리를 절감
    workers = max(1, int(config.get("exporter_workers", 4)))
    port = args.port if args.port else config.get("listen_port", 9640)

    uvicorn.run(
        "redfish_exporter:app",
        host="0.0.0.0",
        port=port,
        workers=workers,
        log_level=loggerlevel,
        timeout_keep_alive=300,  # 5분 keep-alive timeout
    )
