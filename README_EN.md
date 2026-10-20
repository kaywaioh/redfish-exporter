# Redfish Exporter

This exporter collects hardware information from the Redfish APIs of NVIDIA HGX GPU servers and general-purpose CPU servers and exposes it in Prometheus format.

## Included Files

- `redfish_exporter.py`: FastAPI/uvicorn server and HTTP endpoints
- `collector_async2.py`: Asynchronous Redfish collector
- `config.example.yml`: Sanitized GPU and CPU metric configuration example
- `requirements.txt`: Python dependencies

## Requirements

- Python 3.9 or later
- Network access to the target BMC Redfish HTTPS API
- Valid Redfish credentials with the minimum permissions required for monitoring

## Installation

Create a virtual environment and install the dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
cp config.example.yml config.yml
```

On Windows, activate the virtual environment with:

```powershell
python -m venv .venv
.venv\Scripts\activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
copy config.example.yml config.yml
```

Update the credentials and hostname suffix for each profile in `config.yml`:

```yaml
example_gpu:
  auth:
    username: YOUR_REDFISH_USERNAME
    password: YOUR_REDFISH_PASSWORD
  suffix: -ipmi
  allowed_targets: '^gpu[0-9]{3}$'
```

Do not commit or externally share the populated `config.yml`. To keep the real configuration in another location, set the `REDFISH_CONFIG` environment variable.

## Running the Exporter

Run with the default `config.yml` and configured port:

```bash
python redfish_exporter.py
```

Run with a configuration file stored elsewhere or override the port:

```bash
REDFISH_CONFIG=/secure/path/config.yml python redfish_exporter.py --port 9640
```

Logging options:

| Option | Level |
|---|---|
| (none) | `WARNING` (default) |
| `-i`, `--info` | `INFO` |
| `-d`, `--debug` | `DEBUG` |
| `-w`, `--warning` | `WARNING` |
| `-e`, `--error` | `ERROR` |
| `-l FILE`, `--logging FILE` | Write logs to `FILE` instead of stdout |

The options apply to every worker process. They are passed to workers through the `REDFISH_LOG_LEVEL` and `REDFISH_LOG_FILE` environment variables, which can also be set directly. Uvicorn's own logs, including access logs, stay at `info` unless a level option is given.

## API Usage

Check whether the exporter process is available:

```bash
curl http://127.0.0.1:9640/
```

Collect a single module:

```bash
curl "http://127.0.0.1:9640/system?target=SERVER_NAME&code=example_gpu&metric_mode=stable"
```

Collect multiple modules in a single scrape:

```bash
curl "http://127.0.0.1:9640/metrics/system,thermal,fans?target=SERVER_NAME&code=example_gpu&metric_mode=stable"
```

Pass the server name without the configured suffix in `target`. For example, if the target is `gpu001` and the suffix is `-ipmi`, the exporter connects to `https://gpu001-ipmi`.

Query parameters:

| Parameter | Description |
|---|---|
| `target` | Target server name without the configured BMC suffix. Only letters, digits, `-` and `.` are accepted; other values return `400` |
| `code` | Configuration profile, such as `example_gpu` or `example_cpu` |
| `metric_mode` | `stable` (default) uses a fixed `module` and `metric` label schema. `legacy` also puts each value into a label, which creates a new series whenever a reading changes |

## Main Features

- Runs selected modules concurrently within a scrape
- Limits concurrent Redfish requests per BMC
- Cancels modules that exceed `scrape_timeout_seconds` (default 50) and reports them as `health{status="timeout"}` and `redfish_module_up 0`
- Shares responses for identical Redfish paths within the same scrape. A count-only module reuses the `$expand` response of another module that reads the same collection in that scrape
- `prefer_expanded_members` modules use the members that the `$expand` response expanded and request only the members it left unexpanded
- Reuses member data embedded in collection responses
- Supports combined module requests through `/metrics/{module1,module2,...}`
- Converts Redfish status strings to consistent numeric values
- Preserves original status strings in `raw_*` labels. These labels are attached to every sample of the same device, including gauge values, so a query can read a device's status from any of its samples. Because of this, a status change also starts a new series for the device's gauge values.
- Stores Redfish `true`/`false` as 1/0 for values with `type: boolean` (other values are skipped; no `raw_*` label). Metric report modules do the same for names listed in `metric_boolean_names`. Examples: `RowRemappingFailed`, `SRAMECCErrorThresholdExceeded`
- Filters expired or invalid event-log samples
- Exposes collection health and performance metrics

## Exporter Health Metrics

| Metric | Description |
|---|---|
| `redfish_scrape_up` | Whether all selected modules completed successfully |
| `redfish_module_up` | Whether an individual module completed successfully. Emitted once for every requested module, including names not found in the configuration (0, with `health{status="unknown_module"}`) |
| `redfish_module_samples` | Number of finite samples emitted by a module |
| `redfish_scrape_duration_seconds` | Total scrape duration for the target |

Hardware values are emitted through the common `health` metric and identified by labels such as `target`, `module`, and `metric` when stable mode is enabled.

Example:

```text
health{target="gpu001",module="gpu_environment_1",metric="TemperatureCelsius"} 42
```

## Status Codes

| Value | Meaning |
|---:|---|
| 0 | OK, Enabled, Operable, Normal, LinkUp, or On |
| 1 | Critical, Degraded, Error, or LinkDown |
| 2 | Warning, Starting, Training, PoweringOn, or PoweringOff |
| 5 | Unknown |
| 6 | Absent, Disabled, or Off |
| 7 | PresentUnused |
| 500 | Unmapped status value |

A failed Redfish request or an empty response produces no `health` sample for that module. Use `redfish_module_up` (0 on failure) and `redfish_module_samples` to detect these cases.

## Configuration Notes

The included configuration defines profiles for the hardware used in the original deployment. Redfish resource paths and OEM properties can differ between vendors, server models, and firmware versions. Review and test every configured module against your own hardware before production use.

Important profile settings include:

| Setting | Description |
|---|---|
| `suffix` | Suffix appended to the supplied target name |
| `request_concurrency` | Maximum concurrent Redfish requests per target |
| `request_timeout_seconds` | Timeout for an individual Redfish request |
| `request_retries` | Number of retries for transient failures |
| `scrape_timeout_seconds` | Overall limit for one scrape, including login (default 50) |
| `probe_service_root` | Request `/redfish/v1` before each scrape and emit `health{module="login"}` (default `false`). The service root is unauthenticated, so this checks reachability, not credentials. Wrong credentials show up as HTTP 401 warnings and `redfish_module_up 0` |
| `allowed_targets` | Regular expression that `target` must fully match for this profile |
| `event_max_age_seconds` | Maximum age of event-log samples |
| `exclude_message_ids`, `exclude_message_pattern` | Per event module. Drop entries whose `MessageId` is in the list or whose `Message` matches the regular expression, before `max_entries` is applied. Useful for audit events caused by the exporter's own logins (for example `Event1.0.LoginWeb`, `Event1.0.RedfishSessionCreated`), which otherwise create a new series per entry and push real events out of the latest-N window |
| `request_recent_only` | Per event module. Request only entries newer than the maximum age with `$filter=Created gt '<time>'` (plus `recent_filter_margin_seconds`, default 300, for clock skew). If the BMC ignores the filter the output is the same; if it returns an error the full log is requested again |
| `metric_mode` | Default metric output mode for the profile (`stable` if omitted) |

### Scrape Timeout

`scrape_timeout_seconds` bounds how long one scrape may hold a BMC and an exporter thread. Modules that are still running at the limit are cancelled; modules that finished are still returned. When planning scrape jobs:

- Set the scraper timeout (Prometheus `scrape_timeout`, Telegraf `timeout`) about 10 seconds above `scrape_timeout_seconds`, so the partial result arrives before the scraper gives up.
- If a module list regularly hits the limit, split it into several smaller scrape URLs instead of raising the limit. Long scrapes add load to the BMC.
- If a single module cannot finish within the limit on its own (for example, a large firmware inventory), set `scrape_timeout_seconds` in that module's config. Only scrapes that include the module get the longer limit; raise the scraper timeout to match.
- Requests are served roughly in the order modules are listed in the URL, so list the most important modules first.
- A timeout sets `redfish_scrape_up` to 0 even though the BMC is reachable. Alerts that treat `redfish_scrape_up == 0` as a connection failure should check `health{status="timeout"}` to tell the two apart.

## Security Notes

- Use a dedicated, least-privilege BMC monitoring account.
- Restrict the real configuration file, for example with `chmod 600 config.yml`.
- Expose the exporter port only to approved monitoring systems.
- Set `allowed_targets` (a regular expression matched against the whole `target`) on every profile. Without it, any hostname passed as `target` receives that profile's credentials, and the exporter logs a warning at startup.
- Never include real credentials in support bundles, Git repositories, or shared ZIP files.
- The current Redfish client disables TLS certificate verification to support private BMC certificates. Environments with a trusted CA should strengthen the `verify` setting in `collector_async2.py`.

## Running Tests

The tests use only the standard library and never connect to a BMC:

```bash
python -m unittest discover -s tests -v
```

Collector tests run even without the runtime packages installed. The HTTP endpoint tests in `tests/test_app.py` run when `fastapi`, `PyYAML`, `httpx`, `uvicorn` and `anyio` are installed (as after `pip install -r requirements.txt`) and are skipped otherwise.

## Troubleshooting

Run the exporter with debug logging:

```bash
python redfish_exporter.py --debug
```

If a module returns no data:

1. Verify that the target hostname and configured suffix resolve correctly.
2. Confirm HTTPS connectivity to the BMC.
3. Verify the Redfish credentials and account permissions.
4. Check whether the resource path exists on the target server model.
5. Inspect `redfish_module_up` and `redfish_module_samples` for the affected module.

If scrapes are slow or time out, reduce the number of modules per request, increase the scrape interval, and review `request_concurrency` before increasing worker counts.

## License

This project is distributed under the MIT License. See `LICENSE` for details.
