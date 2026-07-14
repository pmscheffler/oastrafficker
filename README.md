# OpenAPI Demo Traffic Generator

This script reads an OpenAPI 3.x definition and generates controlled traffic for an authorized demonstration application. It accepts a JSON or YAML OpenAPI file, or a ZIP containing one.

For the supplied Sentence API bundle, it automatically selects:

`api-security-demo-swagger-sentence-api-swagger-v3-26-04-20_inventory.json`

The inventory OAS defines GET, POST, and DELETE operations for `adjectives`, `animals`, and `locations` under `/api`.

## Behaviour

- Sends 250 primary requests by default.
- Uses a read-heavy mix with POST and DELETE traffic.
- Generates JSON bodies from OpenAPI examples and schemas.
- Tracks IDs returned by successful POST requests.
- Deletes only records created during the current run.
- Cleans up any created records left at the end, unless `--no-cleanup` is used.
- Sends 15% benign out-of-OAS traffic by default.
- Supports API-key, bearer-token, and custom-header authentication.
- Prints request/status/latency summaries and can export a CSV.

The out-of-OAS traffic uses benign GET, HEAD, and OPTIONS calls to paths such as:

- `/api/v0/animals`
- `/api/v1/animals`
- `/api/v2/locations`
- `/api/legacy/adjectives`
- `/api/colors` and `/api/sizes`
- `/api/health`, `/api/status`, and `/api/metrics`
- `/api/swagger.json` and `/api/openapi.json`

`colors` and `sizes` appear in the discovery/shadow files in the uploaded bundle but are not present in the inventory OAS, making them useful demonstration traffic.

## Install

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

On PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install -r requirements.txt
```

## Dry run first

```bash
python oas_traffic_generator.py \
  ves-io-http-loadbalancer-sentence-api-app.zip \
  --base-url https://YOUR-DEMO-HOST/api \
  --requests 30 \
  --dry-run \
  --verbose
```

## Generate 250 requests

```bash
python oas_traffic_generator.py \
  ves-io-http-loadbalancer-sentence-api-app.zip \
  --base-url https://YOUR-DEMO-HOST/api \
  --requests 250 \
  --concurrency 8 \
  --oos-ratio 0.15 \
  --csv traffic-results.csv
```

The OAS includes an API key named `my-key` for some Animal operations and bearer authentication for Location operations. Supply credentials through environment variables:

```bash
export SENTENCE_API_KEY='your-api-key'
export SENTENCE_BEARER_TOKEN='your-jwt'
```

PowerShell:

```powershell
$env:SENTENCE_API_KEY = 'your-api-key'
$env:SENTENCE_BEARER_TOKEN = 'your-jwt'
```

You can also pass them directly:

```bash
python oas_traffic_generator.py app.zip \
  --base-url https://YOUR-DEMO-HOST/api \
  --api-key 'your-api-key' \
  --bearer-token 'your-jwt'
```

Without credentials, protected operations are still sent and may return `401` or `403`, which may be useful in an API-security demonstration.

## Useful options

```text
-n, --requests N         Primary request count; default 250
--concurrency N          Concurrent workers; default 8
--oos-ratio RATIO        Out-of-OAS fraction; default 0.15
--min-delay SECONDS      Minimum worker pause; default 0.01
--max-delay SECONDS      Maximum worker pause; default 0.15
--timeout SECONDS        Per-request timeout; default 8
--header NAME:VALUE      Add a header; repeatable
--insecure               Disable TLS certificate verification
--no-cleanup             Leave objects created by the run in place
--csv FILE               Export request results
--verbose                Print every request
--dry-run                Plan traffic without sending it
```

Example with an extra demo header and a faster request rate:

```bash
python oas_traffic_generator.py app.zip \
  --base-url https://YOUR-DEMO-HOST/api \
  -n 300 \
  --concurrency 12 \
  --min-delay 0 \
  --max-delay 0.03 \
  --header 'X-Demo-Run:api-security-demo' \
  --csv traffic-results.csv
```

Use this only against systems you own or are authorized to test.

## License

This project is licensed under the GNU General Public License v3.0 or later.
See [LICENSE](LICENSE) for details.
