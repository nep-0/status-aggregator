# API

The aggregator accepts status reports from producers and publishes complete snapshots to ntfy. It does not expose endpoints for fetching snapshots or discovering ntfy topics. Devices subscribe directly to the topic provisioned for them.

## Submit a report

`POST /v1/reports`

Send a JSON body conforming to [status-report-v1.schema.json](../schemas/status-report-v1.schema.json). Authenticate with the source's bearer token over HTTPS:

```http
POST /v1/reports HTTP/1.1
Host: status.example.net
Authorization: Bearer <source-token>
Content-Type: application/json

{
  "schema": "status.report",
  "version": 1,
  "message_id": "01JH7Q2T6W9Y7K7J6M7Q3M2P8A",
  "stream": "home",
  "source": {
    "id": "codex-runtime",
    "label": "Codex"
  },
  "entity": {
    "id": "session-7f31",
    "type": "agent_session",
    "label": "Implement status protocol"
  },
  "sequence": 17,
  "sent_at_ms": 1797228000000,
  "lease_ms": 90000,
  "status": {
    "condition": "ok",
    "state": "running",
    "since_ms": 1797227520000
  },
  "summary": "Implementing status protocol"
}
```

Required fields and types are defined in the schema. `stream` names a configured logical stream, not an ntfy topic. The aggregator authorizes the bearer token for the report's `source.id` and stream; source IDs in the body are not credentials.

The current report identity is `(stream, source.id, entity.id)`. If `entity` is omitted, the report represents the source itself within that stream. A source may report multiple entities, such as concurrent agent sessions. `sequence` increases monotonically per identity. `message_id` identifies a request and should remain the same when retrying it.

`sent_at_ms` and `status.since_ms` are Unix milliseconds. The aggregator uses its own receive time and `lease_ms` to determine report freshness; producer clocks do not determine expiry. Expired reports are represented as stale/unknown until removed after the configured retention period (default `24h`). `data` is optional source-specific JSON and should contain only information appropriate for the stream's subscribers.

### Responses

- `202 Accepted`: report stored; the response may include the resulting stream revision. This does not guarantee delivery to all ntfy subscribers.
- `400 Bad Request`: malformed JSON or schema violation.
- `401 Unauthorized`: missing or invalid bearer token.
- `403 Forbidden`: token is not authorized for the report's source or stream.
- `409 Conflict`: stale sequence number or conflicting reuse of a message ID.
- `413 Content Too Large`: request exceeds the configured body limit.
- `429 Too Many Requests`: producer rate limit exceeded.
- `5xx`: temporary server failure; retry with the same `message_id` and sequence.

Producers should retry transient failures with bounded exponential backoff. Do not increment the sequence or create a new message ID for a retry of the same report.

## Snapshot publishing

For every accepted report that changes a stream's aggregate state, the aggregator publishes a complete `status.snapshot` payload to that stream's configured ntfy topic. The payload conforms to [status-snapshot-v1.schema.json](../schemas/status-snapshot-v1.schema.json). Revisions increase independently per stream. Periodic republishing may be used so reconnecting devices receive a recent complete view.

Topic names and ntfy server settings are deployment configuration and are provisioned out of band to devices. Treat an unguessable public topic name as a bearer secret: anyone who learns it may subscribe or publish. Do not put private data in snapshots, and rotate the topic if its name is disclosed. The aggregator's ntfy publish credential stays only in its deployment environment.
