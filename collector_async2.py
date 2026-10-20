import logging
import time
import math
import re
import asyncio
import concurrent.futures
import random
from datetime import datetime, timezone

import httpx
from ping3 import ping
from prometheus_client.metrics_core import GaugeMetricFamily


class AsyncRedfishMetricsCollector:
    # 다수 서버 동시 처리용 비동기 Redfish 메트릭 수집기

    def __init__(self, module, host, config, metric_mode=None):
        # module: 쉼표로 구분된 모듈 문자열 또는 all
        # host: 서버 호스트명
        # config: 서버 유형별 설정
        self._base_host = host
        self._config = config
        self._timeout = max(1, int(config.get('request_timeout_seconds', 45)))
        self._client = None
        # 대상별 BMC 동시 요청 수를 제한하여 Redfish 과부하를 방지
        self._request_concurrency = max(1, int(config.get('request_concurrency', 2)))
        self._request_semaphore = None
        # 일시적인 타임아웃과 BMC 과부하 응답만 제한적으로 재시도
        self._request_retries = max(0, int(config.get('request_retries', 1)))
        self._retry_backoff = max(0.1, float(config.get('retry_backoff_seconds', 1.0)))
        self._retry_statuses = {429, 500, 502, 503, 504}
        # 응답 없는 BMC가 수집 스레드를 오래 점유하지 않도록 scrape 전체 시간 제한
        self._scrape_timeout = max(1.0, float(config.get('scrape_timeout_seconds', 50)))
        # 오래된 이벤트의 반복 저장과 retention 오류를 방지
        self._event_max_age_seconds = max(
            0,
            int(config.get('event_max_age_seconds', 3600)),
        )
        self._event_future_tolerance_seconds = max(
            0,
            int(config.get('event_future_tolerance_seconds', 300)),
        )
        # request_recent_only 모듈의 $filter 기준 시각에 더하는 여유(초).
        # exporter와 BMC의 시계 차이로 경계의 이벤트를 놓치지 않기 위함이며,
        # 정확한 나이 판정은 응답을 받은 뒤 기존 로직이 다시 한다.
        self._recent_filter_margin_seconds = max(
            0,
            int(config.get('recent_filter_margin_seconds', 300)),
        )
        self._enable_ping_check = bool(config.get('enable_ping_check', False))
        # 서비스 루트(/redfish/v1)는 Redfish 표준상 인증 없이 열려 있어 계정 확인이 되지 않으므로
        # 기본으로 끄고, 계정 오류는 각 모듈의 HTTP 401과 redfish_module_up=0으로 드러나게 한다.
        self._probe_service_root = bool(config.get('probe_service_root', False))
        # 한 exporter scrape 안에서 여러 모듈이 같은 Redfish URL을 사용할 때
        # 동일 응답을 공유한다. BMC 요청 수와 응답 지연을 줄이되 scrape 간에는
        # 캐시하지 않아 최신성은 유지한다.
        self._data_tasks = {}
        # metric_mode=stable이면 값 이름만 고정 label로 저장 (기본값).
        # legacy는 측정값을 label에 넣어 scrape마다 새 시계열을 만들므로 명시할 때만 사용
        self._metric_mode = metric_mode or config.get('metric_mode', 'stable')
        self._stable_metric_labels = self._metric_mode == 'stable'

        # config에서 인증 정보 및 설정 가져오기
        self._username = config.get('auth', {}).get('username')
        self._password = config.get('auth', {}).get('password')
        self._suffix = config.get('suffix', '-ipmi')
        self._host = f"{host}{self._suffix}"

        # 전체 메트릭 설정
        all_metrics_config = config.get('metrics', {})

        # 모듈 파싱 및 필터링
        # config에 없는 모듈 이름도 redfish_module_up=0으로 드러나도록 따로 보관한다.
        self._unknown_modules = []
        if module == 'all':
            self._metrics_config = all_metrics_config
            self._selected_modules = list(all_metrics_config.keys())
        else:
            requested_modules = [m.strip() for m in module.split(',')]
            self._selected_modules = requested_modules

            self._metrics_config = {
                k: v for k, v in all_metrics_config.items()
                if k in requested_modules
            }

            available_modules = set(all_metrics_config.keys())
            invalid_modules = set(requested_modules) - available_modules
            if invalid_modules:
                logging.warning(f"Requested modules not found in config: {invalid_modules}")
                logging.warning(f"Available modules: {available_modules}")
            self._unknown_modules = [
                name for name in dict.fromkeys(requested_modules)
                if name and name not in available_modules
            ]

        self._module_sample_counts = {
            group_name: 0 for group_name in self._metrics_config
        }

        # 상태 매핑 딕셔너리
        # PowerState: On은 정상(0), Off는 Disabled와 같은 6, 전환 중은 Starting과 같은 2
        self._status_map = {
            'on': 0, 'off': 6, 'poweringon': 2, 'poweringoff': 2,
            'absent': 6, 'ok': 0,
            'operable': 0, 'enabled': 0, 'good': 0, 'normal': 0,
            'goodinuse': 0, 'critical': 1, 'degraded': 1,
            'error': 1, 'warning': 2, 'unknown': 5,
            'linkup': 0, 'linkdown': 1, 'nolink': 1,
            'starting': 2, 'training': 2, 'dormant': 2,
            'lowerlayerdown': 1, 'disabled': 6,
            'null': 5, 'none': 5, 'presentunused': 7,
            'mapping_fail': 500,
        }

        self._start_time = time.time()

    def _base_labels(self, **labels):
        # 모든 메트릭에 실제 수집 대상 노드를 포함한다.
        result = {'target': self._base_host}
        result.update({key: str(value) for key, value in labels.items()})
        return result

    def _map_status(self, status):
        # 상태 문자열을 숫자 코드로 변환한다.
        if not status or status == 'None':
            return 5  # unknown
        return self._status_map.get(str(status).lower(), 500)

    def _safe_get(self, data, *keys, default='None'):
        # 중첩 데이터에서 값을 안전하게 조회한다.
        result = data
        for key in keys:
            if isinstance(result, dict):
                result = result.get(key, default)
            elif isinstance(result, list) and isinstance(key, int):
                result = result[key] if 0 <= key < len(result) else default
            else:
                return default
        # 0, 0.0, False도 유효한 Redfish 값이므로 보존
        return str(result).strip() if result is not None and result != 'None' else default

    def _get_value_from_path(self, data, path):
        # 경로 목록으로 중첩 값을 조회한다.
        if not path:
            return 'None'
        return self._safe_get(data, *path)

    def _parse_boolean(self, raw_value):
        # Redfish true/false를 1/0으로 변환한다. 그 외 값은 저장하지 않는다.
        return {'true': 1.0, 'false': 0.0}.get(str(raw_value).strip().lower(), math.nan)

    def _parse_duration_seconds(self, raw_value):
        # Redfish ISO-8601 기간을 초로 변환한다.
        value = str(raw_value).strip()
        if value in ('', 'None', 'null', 'NoneType'):
            return math.nan

        try:
            return float(value)
        except (ValueError, TypeError):
            pass

        match = re.fullmatch(
            r'P(?:(?P<days>\d+(?:\.\d+)?)D)?'
            r'(?:T(?:(?P<hours>\d+(?:\.\d+)?)H)?'
            r'(?:(?P<minutes>\d+(?:\.\d+)?)M)?'
            r'(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?',
            value,
        )
        # 'P', 'PT', 'P1DT'처럼 숫자 구성요소가 없는 값은 형식 오류로 본다 (0초로 기록하지 않음)
        if (
            not match
            or not any(match.groupdict().values())
            or value.endswith('T')
        ):
            logging.debug(f"Unrecognized Redfish duration: {value}")
            return math.nan

        parts = match.groupdict(default='0')
        return (
            float(parts['days']) * 86400
            + float(parts['hours']) * 3600
            + float(parts['minutes']) * 60
            + float(parts['seconds'])
        )

    def _parse_event_timestamp(self, raw_value):
        # Redfish 생성 시각을 Prometheus 표본 시각으로 변환한다.
        value = str(raw_value or '').strip()
        if value in ('', 'None', 'null'):
            return None
        try:
            normalized = value[:-1] + '+00:00' if value.endswith('Z') else value
            parsed = datetime.fromisoformat(normalized)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except ValueError:
            logging.warning(f"Invalid Redfish event timestamp: {value}")
            return None

    def connection_check(self):
        # ping3를 사용하여 연결을 확인한다.
        try:
            logging.debug(f"Target {self._host}: Ping Check")
            result = ping(self._host)

            if result is not None and result is not False:
                self._metrics.add_sample(
                    'health', value=1,
                    labels=self._base_labels(module='connection', status='OK')
                )
                logging.debug(f"Target {self._host}: Connection Check OK")
                return True
            else:
                self._metrics.add_sample(
                    'health', value=0,
                    labels=self._base_labels(module='connection', status='Fail')
                )
                logging.warning(f"Target {self._host}: Connection check failed")
                return False
        except Exception as e:
            logging.warning(f"Target {self._host}: Connection check error: {e}")
            self._metrics.add_sample(
                'health', value=0,
                labels=self._base_labels(module='connection', status='Error')
            )
            return False

    async def redfish_login(self):
        # 비동기 Redfish 연결을 생성한다.
        try:
            logging.debug(f"Target {self._host}: Creating async HTTP client")

            # 비동기 HTTP 연결 생성: 인증서 검증 제외, 제한 시간 적용
            self._client = httpx.AsyncClient(
                base_url=f"https://{self._host}",
                auth=(self._username, self._password),
                timeout=self._timeout,
                verify=False,  # SSL 검증 비활성화
                # 동시 실행 제한과 동일하게 연결 수도 대상별로 제한
                limits=httpx.Limits(
                    max_connections=self._request_concurrency,
                    max_keepalive_connections=self._request_concurrency,
                )
            )

            if not self._probe_service_root:
                return True

            # 필요할 때만 Redfish 서비스 루트로 인증 확인
            response = await self._request("/redfish/v1")

            if response is not None and response.status_code == 200:
                self._metrics.add_sample(
                    'health', value=1,
                    labels=self._base_labels(module='login', status='OK')
                )
                logging.debug(f"Target {self._host}: Async login OK")
                return True
            else:
                self._metrics.add_sample(
                    'health', value=0,
                    labels=self._base_labels(module='login', status='Failed')
                )
                status_code = response.status_code if response is not None else 'request_failed'
                logging.error(f"Target {self._host}: Login failed with status {status_code}")
                return False

        except Exception as e:
            self._metrics.add_sample(
                'health', value=0,
                labels=self._base_labels(module='login', status='Failed')
            )
            logging.error(f"Target {self._host}: Authorization Error: {e}")
            return False

    async def _request(self, path):
        # 동시 요청 제한과 재시도 간격을 적용한다.
        if self._request_semaphore is None:
            self._request_semaphore = asyncio.Semaphore(self._request_concurrency)

        for attempt in range(self._request_retries + 1):
            try:
                async with self._request_semaphore:
                    response = await self._client.get(path)

                if response.status_code == 200:
                    return response

                if (
                    response.status_code not in self._retry_statuses
                    or attempt >= self._request_retries
                ):
                    logging.warning(
                        f"Target {self._host}: HTTP {response.status_code} for {path}"
                    )
                    return response
            except (httpx.TimeoutException, httpx.TransportError) as err:
                if attempt >= self._request_retries:
                    logging.error(f"Target {self._host}: Error fetching {path}: {err}")
                    return None

            # 재시도 폭주를 피하기 위해 대상별로 짧은 지연을 분산
            delay = self._retry_backoff * (2 ** attempt) + random.uniform(0, 0.25)
            await asyncio.sleep(delay)

        return None

    async def _fetch_redfish_data(self, path):
        # Redfish JSON 응답을 실제로 한 번 조회한다.
        response = await self._request(path)
        if response is None or response.status_code != 200:
            return None
        try:
            return response.json()
        except ValueError as err:
            logging.error(f"Target {self._host}: Invalid JSON for {path}: {err}")
            return None

    async def _get_redfish_data(self, path):
        # 동일 scrape의 concurrent module들이 같은 path를 요청하면 in-flight
        # task를 공유한다. 실패 결과도 해당 scrape 동안 공유해 재폭주를 막는다.
        task = self._data_tasks.get(path)
        if task is None:
            task = asyncio.create_task(self._fetch_redfish_data(path))
            self._data_tasks[path] = task
        return await task

    def _metric_name_from_property(self, metric_property, group_config):
        # 원격 측정 속성을 설정된 고정 메트릭명으로 변환한다.
        property_path = str(metric_property or '').rstrip('/')
        for rule in group_config.get('metric_name_rules', []):
            pattern = rule.get('pattern')
            metric_name = rule.get('name')
            if pattern and metric_name and re.search(
                pattern,
                property_path,
                flags=re.IGNORECASE,
            ):
                return metric_name

        fallback_name = group_config.get('unmatched_metric_name')
        if fallback_name:
            return fallback_name
        return property_path.rsplit('/', 1)[-1] if property_path else 'Unknown'

    def _process_metric_report_item(self, group_name, group_config, item):
        # 원격 측정 항목을 저카디널리티 메트릭으로 변환한다.
        metric_property = str(item.get('MetricProperty', ''))
        source_metric_name = self._metric_name_from_property(
            metric_property,
            group_config,
        )
        include_names = set(group_config.get('metric_names', []))
        if include_names and source_metric_name not in include_names:
            return False
        metric_name = group_config.get('metric_aliases', {}).get(
            source_metric_name,
            source_metric_name,
        )

        labels = self._base_labels(module=group_name, metric=metric_name)
        extractors = group_config.get('metric_label_extractors', {})
        for label_name, pattern in extractors.items():
            match = re.search(pattern, metric_property)
            if match:
                labels[label_name] = match.group(1)

        if group_config.get('require_gpu_id') and 'GPU_ID' not in labels:
            return False

        raw_value = item.get('MetricValue')
        if source_metric_name in set(group_config.get('metric_status_names', [])):
            numeric_value = self._map_status(raw_value)
        elif source_metric_name in set(group_config.get('metric_boolean_names', [])):
            numeric_value = self._parse_boolean(raw_value)
        elif source_metric_name.endswith('Duration'):
            numeric_value = self._parse_duration_seconds(raw_value)
        else:
            try:
                numeric_value = float(raw_value)
            except (TypeError, ValueError):
                return False

        # 유효하지 않은 수치는 InfluxDB 저장 대상에서 제외
        if not math.isfinite(numeric_value):
            return False

        self._metrics.add_sample('health', value=numeric_value, labels=labels)
        self._module_sample_counts[group_name] += 1
        return True

    def _has_embedded_metric_data(self, group_config, member):
        # 확장된 항목에 실제 수집 필드가 있는지 확인한다.
        value_configs = group_config.get('metrics', {}).get('values', [])
        return any(
            self._get_value_from_path(member, value_config.get('path', []))
            != 'None'
            for value_config in value_configs
        )

    def _expanded_path(self, base_path):
        separator = '&' if '?' in base_path else '?'
        return f"{base_path}{separator}$expand=."

    def _recent_only_query(self, group_config):
        # 이벤트 모듈이 최근 항목만 요청하도록 $filter 쿼리를 만든다.
        # BMC가 필터를 무시해도 응답 후 나이 판정으로 결과는 같고, 오류면 필터 없이 다시 요청한다.
        if not group_config.get('request_recent_only', False):
            return None
        max_age_seconds = max(
            0,
            int(group_config.get(
                'max_sample_age_seconds',
                self._event_max_age_seconds,
            )),
        )
        if not max_age_seconds:
            return None
        since = datetime.fromtimestamp(
            time.time() - max_age_seconds - self._recent_filter_margin_seconds,
            tz=timezone.utc,
        ).strftime('%Y-%m-%dT%H:%M:%SZ')
        # 운영 BMC에서 확인한 형태: 공백 %20, 따옴표 %27, 시각의 ':'는 그대로
        return f"$filter=Created%20gt%20%27{since}%27"

    def _is_excluded_event(self, group_config, entry):
        # exclude_message_ids / exclude_message_pattern에 맞는 이벤트 항목인지 확인한다.
        # 예: exporter 자신의 로그인으로 생기는 감사 이벤트(LoginWeb, RedfishSessionCreated)
        if not isinstance(entry, dict):
            return False
        excluded_ids = group_config.get('exclude_message_ids') or []
        if excluded_ids and entry.get('MessageId') in excluded_ids:
            return True
        pattern = group_config.get('exclude_message_pattern')
        return bool(pattern and re.search(pattern, str(entry.get('Message', ''))))

    def _shares_expanded_collection(self, group_config):
        # 같은 scrape에 같은 목록을 $expand로 받는 모듈이 있는지 확인한다.
        base_path = group_config.get('base_path')
        return any(
            other is not group_config
            and other.get('base_path') == base_path
            and other.get('iterate')
            and other.get('prefer_expanded_members', False)
            for other in self._metrics_config.values()
        )

    async def _collect_metric_group(self, group_name, group_config):
        # 메트릭 그룹을 비동기로 수집한다.
        base_path = group_config.get('base_path')
        if not base_path:
            logging.warning(f"No base_path for {group_name}")
            return False

        iterate_key = group_config.get('iterate')
        iterate_field = group_config.get('iterate_field')
        prefer_expanded_members = bool(
            iterate_key and group_config.get('prefer_expanded_members', False)
        )

        # 지원 장비에서는 목록 항목을 한 번의 요청으로 확장
        request_path = base_path
        if prefer_expanded_members:
            request_path = self._expanded_path(base_path)
        elif (
            group_config.get('collection_count_only', False)
            and self._shares_expanded_collection(group_config)
        ):
            # 개수만 세는 모듈은 같은 목록의 확장 응답을 함께 사용해 BMC 요청을 줄인다.
            # 멤버 수와 @odata.id는 확장 여부와 관계없이 같다.
            request_path = self._expanded_path(base_path)

        recent_only_query = self._recent_only_query(group_config)
        if recent_only_query:
            separator = '&' if '?' in request_path else '?'
            request_path = f"{request_path}{separator}{recent_only_query}"

        # 베이스 데이터 가져오기
        base_data = await self._get_redfish_data(request_path)
        if not base_data and request_path != base_path:
            logging.info(
                f"Target {self._host}: Query {request_path[len(base_path):]} unsupported "
                f"for {group_name}; falling back to {base_path}"
            )
            base_data = await self._get_redfish_data(base_path)
        if not base_data:
            logging.warning(f"Failed to get data for {group_name} at {base_path}")
            return False

        # 대규모 목록 감사에서는 개별 항목 대신 개수만 저장
        if group_config.get('collection_count_only', False):
            collection_field = group_config.get('collection_field', 'Members')
            members = base_data.get(collection_field, [])
            if not isinstance(members, list):
                return False

            member_pattern = group_config.get('collection_member_pattern')
            if member_pattern:
                members = [
                    member for member in members
                    if isinstance(member, dict)
                    and re.search(
                        member_pattern,
                        str(member.get('@odata.id', '')),
                    )
                ]

            labels = self._base_labels(module=group_name)
            for label_name, label_value in group_config.get(
                'static_labels',
                {},
            ).items():
                labels[label_name] = str(label_value)

            member_count = len(members)
            count_labels = labels.copy()
            count_labels['metric'] = 'MemberCount'
            self._metrics.add_sample(
                'health',
                value=member_count,
                labels=count_labels,
            )
            self._module_sample_counts[group_name] += 1

            expected_count = group_config.get('expected_member_count')
            if expected_count is not None:
                missing_labels = labels.copy()
                missing_labels['metric'] = 'MissingCount'
                self._metrics.add_sample(
                    'health',
                    value=max(int(expected_count) - member_count, 0),
                    labels=missing_labels,
                )
                self._module_sample_counts[group_name] += 1
            return True

        # iterate 설정이 있으면 배열 순회
        group_success = True

        if iterate_key:
            # 목록 배열 순회
            members = base_data.get(iterate_key, [])
            use_embedded_data = group_config.get('use_embedded_data', False)
            expanded_data_available = (
                prefer_expanded_members
                and bool(members)
                and all(
                    isinstance(member, dict)
                    and self._has_embedded_metric_data(group_config, member)
                    for member in members
                )
            )

            # 제외할 이벤트는 최신 N개를 고르기 전에 빼서, 반복되는 감사 이벤트가
            # 실제 이벤트를 max_entries 밖으로 밀어내지 않게 한다.
            if use_embedded_data or expanded_data_available:
                kept = [
                    member for member in members
                    if not self._is_excluded_event(group_config, member)
                ]
                if len(kept) != len(members):
                    logging.debug(
                        f"Excluded {len(members) - len(kept)} entries from {group_name}"
                    )
                members = kept

            # 최대 엔트리 제한
            max_entries = group_config.get('max_entries', None)
            if max_entries and len(members) > max_entries:
                logging.info(f"Limiting {group_name} from {len(members)} to {max_entries} entries")
                # 포함된 이벤트는 생성 시각 기준 최신 항목을 선택
                # 시간대 표기가 섞여도 순서가 맞도록 문자열이 아닌 실제 시각으로 정렬하고,
                # 해석할 수 없는 시각은 가장 오래된 항목으로 취급한다.
                if use_embedded_data and all(
                    isinstance(member, dict) and member.get('Created')
                    for member in members
                ):
                    members = sorted(
                        members,
                        key=lambda member: self._parse_event_timestamp(
                            member.get('Created')
                        ) or 0.0,
                    )
                members = members[-max_entries:]

            if use_embedded_data or expanded_data_available:
                # 응답에 포함된 데이터를 사용하여 개별 요청 생략
                for member in members:
                    self._process_metric_data(group_name, group_config, member)
            else:
                # 일부 BMC는 $expand에서 일부 멤버만 확장한다(예: 다른 컨트롤러가 관리하는
                # 펌웨어 항목). 확장된 멤버는 그대로 쓰고, 나머지만 비동기로 동시 수집
                tasks = []
                for member in members:
                    if (
                        prefer_expanded_members
                        and isinstance(member, dict)
                        and self._has_embedded_metric_data(group_config, member)
                    ):
                        if not self._is_excluded_event(group_config, member):
                            self._process_metric_data(group_name, group_config, member)
                        continue
                    member_path = member.get('@odata.id')
                    if member_path:
                        tasks.append(self._get_redfish_data(member_path))

                # 모든 요청을 동시에 실행
                member_data_list = await asyncio.gather(*tasks, return_exceptions=True)

                # 결과 처리
                for member_data in member_data_list:
                    if member_data and not isinstance(member_data, Exception):
                        if self._is_excluded_event(group_config, member_data):
                            continue
                        self._process_metric_data(group_name, group_config, member_data)
                    else:
                        group_success = False

        elif iterate_field:
            # 특정 필드 배열 순회
            items = base_data.get(iterate_field, [])
            emitted_count = 0
            for item in items:
                if group_config.get('metric_report'):
                    if self._process_metric_report_item(group_name, group_config, item):
                        emitted_count += 1
                else:
                    self._process_metric_data(group_name, group_config, item)
            if group_config.get('metric_report') and emitted_count == 0:
                group_success = False
        else:
            # 단일 객체 처리
            self._process_metric_data(group_name, group_config, base_data)

        return group_success

    def _process_metric_data(self, group_name, group_config, data):
        # 단일 객체에서 메트릭을 추출하고 등록한다.
        metrics_config = group_config.get('metrics', {})
        value_configs = metrics_config.get('values', [])
        label_configs = metrics_config.get('labels', [])

        # 모듈명과 고정 라벨 추가
        labels = self._base_labels(module=group_name)
        for label_name, label_value in group_config.get('static_labels', {}).items():
            labels[label_name] = str(label_value)
        for label_config in label_configs:
            label_name = label_config.get('name')

            if 'value' in label_config:
                label_value = str(label_config['value'])
            else:
                label_path = label_config.get('path', [])
                label_value = self._get_value_from_path(data, label_path)

            labels[label_name] = label_value

        # 상태형 Redfish 원문을 보존한다. 숫자 상태 코드는 경보/집계에 사용하고,
        # raw_<metric> 라벨은 API 고유 enum을 운영 화면에서 오해 없이 설명하는 데 사용한다.
        # 동일 장치의 상태 문자열은 제한된 enum이므로 기존 장치 라벨 대비 cardinality 증가는 제한적이다.
        for value_config in value_configs:
            value_type = value_config.get('type', 'status')
            if value_type in ('gauge', 'duration_seconds', 'boolean'):
                continue
            value_name = value_config.get('name')
            raw_value = self._get_value_from_path(data, value_config.get('path', []))
            labels[f'raw_{value_name}'] = str(raw_value)

        # 값 메트릭 수집
        sample_timestamp = None
        timestamp_path = group_config.get('sample_timestamp_path')
        if timestamp_path:
            sample_timestamp = self._parse_event_timestamp(
                self._get_value_from_path(data, timestamp_path)
            )
            # 이벤트는 유효한 Created와 허용 시간 범위가 있을 때만 저장
            if sample_timestamp is None:
                logging.warning(
                    f"Skipping {group_name}: invalid event timestamp"
                )
                return

            max_age_seconds = max(
                0,
                int(group_config.get(
                    'max_sample_age_seconds',
                    self._event_max_age_seconds,
                )),
            )
            sample_age_seconds = time.time() - sample_timestamp
            if (
                max_age_seconds
                and sample_age_seconds > max_age_seconds
            ):
                logging.debug(
                    f"Skipping {group_name}: event age "
                    f"{sample_age_seconds:.0f}s exceeds {max_age_seconds}s"
                )
                return
            if sample_age_seconds < -self._event_future_tolerance_seconds:
                logging.warning(
                    f"Skipping {group_name}: event timestamp is "
                    f"{-sample_age_seconds:.0f}s in the future"
                )
                return

        for value_config in value_configs:
            value_name = value_config.get('name')
            value_path = value_config.get('path', [])
            value_type = value_config.get('type', 'status')
            raw_value = self._get_value_from_path(data, value_path)

            metric_labels = labels.copy()
            if self._stable_metric_labels:
                metric_labels['metric'] = value_name

            if value_type == 'gauge':
                try:
                    numeric_value = float(raw_value)
                except (ValueError, TypeError):
                    numeric_value = math.nan
                    logging.debug(f"Non-numeric gauge value for {group_name}.{value_name}: {raw_value}, using NaN")

                if not self._stable_metric_labels:
                    metric_labels[value_name] = str(raw_value)
            # 기간 값은 초 단위 gauge로 변환
            elif value_type == 'duration_seconds':
                numeric_value = self._parse_duration_seconds(raw_value)
                if not self._stable_metric_labels:
                    metric_labels[value_name] = str(raw_value)
            # true/false는 1/0 gauge로 변환
            elif value_type == 'boolean':
                numeric_value = self._parse_boolean(raw_value)
                if not self._stable_metric_labels:
                    metric_labels[value_name] = str(raw_value)
            else:
                # status 타입
                numeric_value = self._map_status(raw_value)
                if not self._stable_metric_labels:
                    metric_labels[value_name] = raw_value

            # 개별 URL에서도 유효하지 않은 수치는 저장하지 않음
            if not math.isfinite(numeric_value):
                continue

            # 메트릭 추가
            self._metrics.add_sample(
                'health',
                value=numeric_value,
                labels=metric_labels,
                timestamp=sample_timestamp,
            )
            self._module_sample_counts[group_name] += 1

            logging.debug(f"Added metric: {group_name}.{value_name} = {numeric_value} ({raw_value})")

    async def collect_async(self):
        # 내부 비동기 수집을 수행한다.
        logging.getLogger('httpx').setLevel(logging.WARNING)
        # 수집 함수가 만든 이벤트 처리기에 동시 실행 제한을 연결
        self._request_semaphore = asyncio.Semaphore(self._request_concurrency)
        self._data_tasks = {}

        self._metrics = GaugeMetricFamily(
            'health',
            'Server Monitoring Data',
            labels={}
        )
        self._scrape_metrics = GaugeMetricFamily(
            "redfish_scrape_duration_seconds",
            "Server Monitoring Redfish Scrape duration in seconds",
            labels={}
        )
        self._module_metrics = GaugeMetricFamily(
            "redfish_module_up",
            "Redfish module collection success",
            labels={}
        )
        self._module_sample_metrics = GaugeMetricFamily(
            "redfish_module_samples",
            "Finite metric samples emitted by each Redfish module",
            labels={}
        )
        self._scrape_up_metrics = GaugeMetricFamily(
            "redfish_scrape_up",
            "Redfish scrape success",
            labels={}
        )
        self._module_sample_counts = {
            group_name: 0 for group_name in self._metrics_config
        }
        self._scrape_up = 0

        # 모듈별 상태 샘플은 한 번씩만 내보낸다. 중간에 예외가 나도 남은 모듈을 down으로
        # 기록할 수 있도록 이미 기록한 모듈을 기억한다.
        reported_modules = set()

        def report_module(group_name, module_up, sample_count):
            labels = self._base_labels(module=group_name)
            self._module_metrics.add_sample(
                'redfish_module_up', value=module_up, labels=labels,
            )
            # redfish_module_up을 실제로 기록한 뒤에만 기록 완료로 본다
            reported_modules.add(group_name)
            self._module_sample_metrics.add_sample(
                'redfish_module_samples', value=sample_count, labels=labels,
            )

        def mark_selected_modules_down():
            for group_name in self._metrics_config:
                if group_name not in reported_modules:
                    report_module(group_name, 0, 0)

        for group_name in self._unknown_modules:
            self._metrics.add_sample(
                'health', value=0,
                labels=self._base_labels(module=group_name, status='unknown_module'),
            )
            report_module(group_name, 0, 0)

        try:
            if not self._metrics_config:
                logging.warning(f"No valid modules to collect for {self._host}")
                self._metrics.add_sample(
                    'health', value=0,
                    labels=self._base_labels(
                        module='error',
                        status='No valid modules',
                    )
                )
                return

            logging.info(f"Target {self._host}: Collecting modules: {self._selected_modules}")

            if self._enable_ping_check and not self.connection_check():
                mark_selected_modules_down()
                return

            scrape_timeout = self._effective_scrape_timeout()
            deadline = time.monotonic() + scrape_timeout

            try:
                login_ok = await asyncio.wait_for(
                    self.redfish_login(), timeout=self._scrape_timeout,
                )
            except asyncio.TimeoutError:
                logging.error(
                    f"Target {self._host}: Login timed out after {self._scrape_timeout}s"
                )
                login_ok = False
            if not login_ok:
                mark_selected_modules_down()
                return

            # 모든 모듈을 비동기로 동시 수집
            tasks = [
                asyncio.ensure_future(
                    self._collect_metric_group(group_name, group_config)
                )
                for group_name, group_config in self._metrics_config.items()
            ]

            # 제한 시간 안에 끝난 모듈 결과는 유지하고 남은 모듈만 취소
            remaining = max(0.0, deadline - time.monotonic())
            _, pending = await asyncio.wait(tasks, timeout=remaining)
            for task in pending:
                task.cancel()
            for task in self._data_tasks.values():
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                *pending, *self._data_tasks.values(), return_exceptions=True,
            )

            results = []
            for task in tasks:
                if task in pending:
                    results.append(asyncio.TimeoutError())
                    continue
                try:
                    results.append(task.result())
                except Exception as err:
                    results.append(err)

            # 에러 처리
            for i, result in enumerate(results):
                group_name = list(self._metrics_config.keys())[i]
                if isinstance(result, asyncio.TimeoutError):
                    logging.error(
                        f"Target {self._host}: {group_name} timed out after "
                        f"{scrape_timeout}s"
                    )
                    self._metrics.add_sample(
                        'health', value=0,
                        labels=self._base_labels(
                            module=group_name,
                            status='timeout',
                        )
                    )
                    module_up = 0
                elif isinstance(result, Exception):
                    logging.error(f"Error collecting {group_name}: {result}")
                    self._metrics.add_sample(
                        'health', value=0,
                        labels=self._base_labels(
                            module=group_name,
                            status='collection_error',
                        )
                    )
                    module_up = 0
                else:
                    module_up = 1 if result else 0

                report_module(
                    group_name, module_up,
                    self._module_sample_counts.get(group_name, 0),
                )
            self._scrape_up = 1 if (
                not self._unknown_modules
                and all(result is True for result in results)
            ) else 0

        except Exception as err:
            logging.error(f"Target {self._host}: An exception occurred: {err}")
            mark_selected_modules_down()
        finally:
            if self._client:
                try:
                    await self._client.aclose()
                    logging.debug(f"Target {self._host}: Closed async client")
                except Exception as e:
                    logging.debug(f"Target {self._host}: Client close error: {e}")

    def _effective_scrape_timeout(self):
        # 오래 걸리는 모듈(예: 전체 펌웨어 목록)은 모듈 설정의 scrape_timeout_seconds로
        # 그 모듈이 포함된 scrape의 제한 시간만 늘린다. 프로필 값보다 짧아지지는 않는다.
        timeout = self._scrape_timeout
        for group_config in self._metrics_config.values():
            try:
                timeout = max(timeout, float(group_config.get('scrape_timeout_seconds', 0)))
            except (TypeError, ValueError):
                logging.warning("Ignoring invalid module scrape_timeout_seconds")
        return timeout

    def collect(self):
        # Prometheus 호환 동기 수집 인터페이스
        # 실행 중인 이벤트 처리기 확인만 예외로 판단한다. 수집 중 발생한
        # RuntimeError를 "처리기 없음"으로 오인해 수집을 반복하지 않도록 범위를 좁힌다.
        try:
            asyncio.get_running_loop()
            in_event_loop = True
        except RuntimeError:
            in_event_loop = False

        if in_event_loop:
            # 실행 중인 처리기 안에서는 asyncio.run을 쓸 수 없으므로 별도 스레드에서 실행
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                executor.submit(asyncio.run, self.collect_async()).result()
        else:
            # FastAPI 동기 경로(스레드 풀)에서는 현재 스레드에서 실행
            asyncio.run(self.collect_async())

        # 메트릭 반환
        yield self._metrics
        yield self._module_metrics
        yield self._module_sample_metrics
        self._scrape_up_metrics.add_sample(
            'redfish_scrape_up',
            value=self._scrape_up,
            labels=self._base_labels(),
        )
        yield self._scrape_up_metrics

        # 수집 시간 기록
        duration = round(time.time() - self._start_time, 2)
        self._scrape_metrics.add_sample(
            'redfish_scrape_duration_seconds',
            value=duration,
            labels=self._base_labels()
        )
        yield self._scrape_metrics
