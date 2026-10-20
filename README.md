# Redfish Exporter

NVIDIA HGX GPU 서버와 일반 CPU 서버의 Redfish API를 Prometheus 형식으로 노출하는 exporter입니다.

## 포함 파일

- `redfish_exporter.py`: FastAPI/uvicorn 서버와 HTTP endpoint
- `collector_async2.py`: 비동기 Redfish 수집기
- `config.example.yml`: GPU/CPU metric 정의 예시(인증정보 제거됨)
- `requirements.txt`: Python 의존성

## 요구사항

- Python 3.9 이상
- 대상 BMC의 Redfish HTTPS API 접근 권한

## 설치

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp config.example.yml config.yml
```

`config.yml`의 각 profile에서 인증정보와 hostname suffix를 환경에 맞게 수정합니다.

```yaml
example_gpu:
  auth:
    username: YOUR_REDFISH_USERNAME
    password: YOUR_REDFISH_PASSWORD
  suffix: -ipmi
  allowed_targets: '^gpu[0-9]{3}$'
```

실제 `config.yml`에는 인증정보가 있으므로 Git 또는 외부 공유 파일에 포함하지 마십시오. 다른 위치의 설정은 `REDFISH_CONFIG` 환경변수로 지정할 수 있습니다.

## 실행

```bash
python redfish_exporter.py
```

다른 설정 파일이나 포트를 사용할 경우:

```bash
REDFISH_CONFIG=/secure/path/config.yml python redfish_exporter.py --port 9640
```

로그 옵션:

| 옵션 | 수준 |
|---|---|
| (없음) | `WARNING` (기본) |
| `-i`, `--info` | `INFO` |
| `-d`, `--debug` | `DEBUG` |
| `-w`, `--warning` | `WARNING` |
| `-e`, `--error` | `ERROR` |
| `-l 파일`, `--logging 파일` | stdout 대신 파일에 기록 |

옵션은 모든 워커 프로세스에 적용됩니다. 워커에는 `REDFISH_LOG_LEVEL`, `REDFISH_LOG_FILE` 환경변수로 전달되며, 이 환경변수를 직접 지정해도 됩니다. Uvicorn 자체 로그(접속 로그 포함)는 수준 옵션이 없으면 `info`를 유지합니다.

## 확인

Exporter 상태 확인:

```bash
curl http://127.0.0.1:9640/
```

단일 collector 수집:

```bash
curl "http://127.0.0.1:9640/system?target=SERVER_NAME&code=example_gpu&metric_mode=stable"
```

여러 collector 통합 수집:

```bash
curl "http://127.0.0.1:9640/metrics/system,thermal,fans?target=SERVER_NAME&code=example_gpu&metric_mode=stable"
```

`target`에는 `suffix`를 붙이지 않은 서버 이름을 전달합니다. 예를 들어 target이 `gpu001`이고 suffix가 `-ipmi`이면 exporter는 `https://gpu001-ipmi`에 접속합니다.

`metric_mode`는 기본값이 `stable`이며 `module`, `metric` label 구조가 고정됩니다. `legacy`는 측정값도 label에 넣어 값이 바뀔 때마다 새 시계열이 생기므로 필요할 때만 명시하십시오.

## 주요 동작

- 선택된 collector를 한 scrape 안에서 비동기로 실행
- BMC별 동시 요청 수 제한
- `scrape_timeout_seconds`(기본 50초)를 넘긴 모듈은 취소하고 `health{status="timeout"}`, `redfish_module_up 0`으로 표시
- 같은 scrape에서 동일 Redfish path 응답 공유. 개수만 세는 모듈은 같은 목록을 `$expand`로 받는 모듈이 있으면 그 응답을 함께 사용
- `prefer_expanded_members` 모듈은 `$expand` 응답에서 확장된 멤버를 그대로 쓰고, 확장되지 않은 멤버만 따로 요청
- collection 응답에 포함된 member 데이터 재사용
- 상태 문자열을 숫자 코드로 변환하면서 `raw_*` label에 원문 보존. 이 label은 수치(gauge) 값을 포함해 같은 장치의 모든 샘플에 붙으므로, 어느 샘플에서든 장치 상태를 읽을 수 있습니다. 대신 상태가 바뀌면 그 장치의 수치 값도 새 시계열로 시작됩니다.
- 값 `type: boolean`은 Redfish `true`/`false`를 1/0으로 저장(그 외 값은 저장 안 함, `raw_*` label 없음). 보고서 모듈은 `metric_boolean_names`에 이름을 넣으면 같은 방식으로 변환. 예: `RowRemappingFailed`, `SRAMECCErrorThresholdExceeded`
- `redfish_scrape_up`, `redfish_module_up`, `redfish_module_samples`, `redfish_scrape_duration_seconds` 제공. `redfish_module_up`은 요청한 모든 모듈에 대해 한 번씩 나오며, config에 없는 모듈 이름도 0과 `health{status="unknown_module"}`로 표시
- 이벤트 모듈에 `exclude_message_ids`(MessageId 목록) 또는 `exclude_message_pattern`(Message 정규식)을 두면 해당 항목을 `max_entries` 적용 전에 제외. exporter 자신의 로그인으로 생기는 감사 이벤트(예: `Event1.0.LoginWeb`, `Event1.0.RedfishSessionCreated`)가 항목마다 새 시계열을 만들고 실제 이벤트를 최신 N개 밖으로 밀어내는 것을 막음
- 오래된 이벤트 로그의 반복 저장 방지. 이벤트 모듈에 `request_recent_only: true`를 두면 `$filter=Created gt '<시각>'`으로 최근 항목만 요청(기준: `event_max_age_seconds` + 여유 `recent_filter_margin_seconds` 기본 300초). BMC가 필터를 무시해도 결과는 같고, 오류면 전체 로그를 다시 요청
- scrape마다 `/redfish/v1`을 호출하는 로그인 확인(`probe_service_root`)은 기본으로 끔. 서비스 루트는 인증 없이 열려 있어 계정 확인이 되지 않으며, 계정 오류는 HTTP 401 경고 로그와 `redfish_module_up 0`으로 드러남

## Scrape 제한 시간

`scrape_timeout_seconds`는 scrape 한 번이 BMC와 exporter 스레드를 붙잡을 수 있는 최대 시간입니다. 제한 시간에 아직 실행 중인 모듈은 취소되고, 끝난 모듈의 결과는 그대로 반환됩니다.

- 수집기의 timeout(Prometheus `scrape_timeout`, Telegraf `timeout`)은 `scrape_timeout_seconds`보다 10초 정도 길게 설정하십시오. 그래야 수집기가 포기하기 전에 부분 결과를 받습니다.
- 자주 제한 시간에 걸리는 모듈 목록은 제한 시간을 늘리지 말고 여러 URL로 나누십시오. 오래 걸리는 scrape는 BMC 부하를 키웁니다.
- 모듈 하나만으로 제한 시간을 넘는 경우(예: 항목이 많은 펌웨어 목록)에는 그 모듈 설정에 `scrape_timeout_seconds`를 주십시오. 그 모듈이 포함된 scrape만 제한 시간이 늘어나며, 수집기 timeout도 그에 맞춰 늘려야 합니다.
- BMC 요청은 대체로 URL에 적힌 모듈 순서대로 처리되므로 중요한 모듈을 앞에 두십시오.
- 시간 초과가 나면 BMC에 접속되더라도 `redfish_scrape_up`이 0이 됩니다. `redfish_scrape_up == 0`을 접속 실패로 보는 경보는 `health{status="timeout"}`으로 두 경우를 구분해야 합니다.

## 상태 코드

| 값 | 의미 |
|---:|---|
| 0 | OK, Enabled, Operable, Normal, LinkUp, On |
| 1 | Critical, Degraded, Error, LinkDown |
| 2 | Warning, Starting, Training, PoweringOn, PoweringOff |
| 5 | Unknown |
| 6 | Absent, Disabled, Off |
| 7 | PresentUnused |
| 500 | 매핑되지 않은 상태 |

Redfish 요청이 실패하거나 응답이 비어 있으면 해당 모듈의 `health` 샘플은 나오지 않습니다. 이 경우는 `redfish_module_up`(실패 시 0)과 `redfish_module_samples`로 확인하십시오.

## 테스트

테스트는 표준 라이브러리만 사용하며 BMC에 접속하지 않습니다.

```bash
python -m unittest discover -s tests -v
```

수집기 테스트는 실행 패키지가 없어도 동작합니다. HTTP 경로 테스트(`tests/test_app.py`)는 `fastapi`, `PyYAML`, `httpx`, `uvicorn`, `anyio`가 설치된 환경(`pip install -r requirements.txt` 이후)에서 실행되고, 없으면 건너뜁니다.

## 보안 참고

- 모니터링 전용 최소 권한 BMC 계정을 사용하십시오.
- `config.yml` 권한을 제한하십시오(예: `chmod 600 config.yml`).
- Exporter 포트는 필요한 모니터링 서버에서만 접근하도록 제한하십시오.
- 모든 profile에 `allowed_targets`(target 전체와 일치해야 하는 정규식)를 설정하십시오. 설정하지 않으면 `target`으로 들어온 임의의 호스트명에 해당 profile의 인증정보가 전송되며, 시작 시 경고 로그가 남습니다. `target`에 영문, 숫자, `-`, `.` 외의 문자가 있으면 `400`을 반환합니다.
- 현재 Redfish client는 사설 BMC 인증서를 고려해 TLS 인증서 검증을 비활성화합니다. 신뢰 가능한 CA를 사용하는 환경에서는 코드의 `verify` 설정을 강화하는 것이 좋습니다.

