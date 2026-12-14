# Status Aggregator

A small Go service that accepts current status reports from producers, stores them in SQLite, and publishes complete snapshots to ntfy. Devices subscribe directly to their configured ntfy topic and render snapshots locally.

## Features

- Per-source bearer tokens, authorized by source ID and stream.
- Generic reports with optional entities, progress, summaries, and domain-specific data.
- SQLite persistence for current state, sequence history, stream revisions, and pending publications.
- Report leases, stale-state snapshots, and configurable retention (default: 24 hours).
- Transactional outbox with per-stream coalescing and retry after ntfy outages.
- Strict JSON request decoding and bounded request bodies.

## Run Locally

Requires Go 1.27.5 or newer.

Copy `config.example.yaml` to `config.yaml`, set the secret environment variables, and run:

```sh
go run ./cmd/status-aggregator -config config.yaml
```

The example listens on `127.0.0.1:8080`; put a trusted TLS-terminating reverse proxy in front if producers connect remotely. SQLite database files are created at the configured path.

Run checks:

```sh
go test ./...
go vet ./...
```

## Configuration

See [`config.example.yaml`](config.example.yaml). Main settings:

- `server.listen`: HTTP bind address.
- `database.path`: SQLite database path.
- `retention`: duration to retain a report after lease expiry; defaults to `24h` if omitted.
- `ntfy.base_url`: ntfy server URL. `ntfy.publish_token` is optional; omit it when the configured ntfy server accepts unauthenticated publishing.
- `streams`: logical stream names mapped to ntfy topic names.
- `sources`: source IDs, SHA-256 token hashes, and allowed stream names.

Generate a producer token from at least 32 random bytes. Put the raw token in the producer's secret store and configure its SHA-256 hex digest as `token_sha256`. For example:

```sh
openssl rand -hex 32
printf %s "$PRODUCER_TOKEN" | sha256sum
```

The ntfy topic name is a bearer secret with public ntfy topics: anyone who learns it can subscribe or publish. Use a unique, high-entropy topic name, provision it directly to devices, avoid logging it, and do not publish data that must remain confidential. Rotate the topic if it is disclosed.

## Producer API

Submit a report using `POST /v1/reports` with `Authorization: Bearer <source-token>` and `Content-Type: application/json`:

```sh
curl --fail-with-body \
  -H "Authorization: Bearer $PRODUCER_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @report.json \
  http://127.0.0.1:8080/v1/reports
```

The report's `source.id` must match the token's configured source. Its `stream` must be granted to that source. Reports identify current state by `(stream, source.id, entity.id)`; omit `entity` to report the source itself. Sequence numbers increase per identity, and retries reuse the same `message_id` and sequence.

A successful `202 Accepted` means the report and snapshot publication request were durably stored; it does not mean all ntfy subscribers received the message. The service publishes a complete `status.snapshot` to the configured stream topic. Devices should consume snapshots as replacement state, not deltas.

Detailed field definitions and response codes are in [`docs/api.md`](docs/api.md). Wire schemas are in [`schemas/`](schemas/).

## Go SDK

The repository root is also an importable Go package:

```sh
go get github.com/nep-0/status-aggregator
```

Create a client with a source token and submit typed reports:

```go
client, err := statusaggregator.NewClient("https://status.example.net", os.Getenv("STATUS_TOKEN"))
if err != nil {
	return err
}

result, err := client.Submit(ctx, statusaggregator.Report{
	MessageID: "backup-2026-12-14-001",
	Stream:    "home",
	Source:    statusaggregator.Source{ID: "automation.backup", Label: "Nightly backup"},
	Sequence:  42,
	SentAtMS:  time.Now().UnixMilli(),
	LeaseMS:   int64((90 * time.Second).Milliseconds()),
	Status:    statusaggregator.Status{Condition: "ok", State: "running"},
	Summary:   "Backing up photos",
})
if err != nil {
	return err
}
_ = result.Revision
```

The SDK supplies the protocol schema and version when omitted. Producers must persist `message_id` and sequence numbers themselves, and must reuse both when retrying the same report. HTTP failures are returned as `*statusaggregator.HTTPError` with a status code and bounded response body.

## Container

Build locally:

```sh
docker build -t status-aggregator:local .
```

Run with a host config and persistent database directory:

```sh
docker run --rm \
  -p 127.0.0.1:8080:8080 \
  -v "$PWD/config.yaml:/etc/status-aggregator/config.yaml:ro" \
  -v "$PWD/data:/var/lib/status-aggregator" \
  -e NTFY_PUBLISH_TOKEN \
  -e CODEX_RUNTIME_TOKEN_SHA256 \
  -e BACKUP_TOKEN_SHA256 \
  ghcr.io/nep-0/status-aggregator:latest \
  -config /etc/status-aggregator/config.yaml
```

Set `database.path` in the mounted config to `/var/lib/status-aggregator/status.db`. The published image is `ghcr.io/nep-0/status-aggregator`; GitHub Actions publishes it to GitHub Container Registry.

### Docker Compose

[`compose.yaml`](compose.yaml) runs a published GHCR image, keeps SQLite data in the named `status-data` volume, and exposes the API only on host loopback. First, create the deployment config from the example and change its listener and database path:

```sh
cp config.example.yaml config.yaml
```

Set `server.listen` to `"0.0.0.0:8080"` and `database.path` to `/var/lib/status-aggregator/status.db` in `config.yaml`. Use unique ntfy topic names for your installation. Set image and secrets in an untracked `.env` file:

```dotenv
# The Compose image is fixed to ghcr.io/nep-0/status-aggregator:latest.
NTFY_PUBLISH_TOKEN=your-ntfy-publish-token
CODEX_RUNTIME_TOKEN_SHA256=sha256-hex-digest
BACKUP_TOKEN_SHA256=sha256-hex-digest
```

Provide actual source token hashes. Set `NTFY_PUBLISH_TOKEN` only when the ntfy server requires authentication; an empty or omitted value publishes without an Authorization header. Do not commit `.env` or `config.yaml`. Start and update the service with:

```sh
docker compose pull
docker compose up -d
```

The port is bound to `127.0.0.1:8080`; terminate TLS at a trusted reverse proxy for remote producers. Container health can be checked with `curl http://127.0.0.1:8080/readyz`.

## Health Endpoints

- `GET /healthz`: process liveness.
- `GET /readyz`: SQLite readiness.

## License

Licensed under the Apache License, Version 2.0. See [`LICENSE`](LICENSE).
