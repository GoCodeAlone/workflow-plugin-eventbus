# Migration: v0.1.0 → v0.2.0

## TL;DR

1. Bump pin: `.wfctl-lock.yaml` → `workflow-plugin-eventbus@v0.2.0`.
2. Rename module types in YAML configs:
   - `infra.eventbus` → `eventbus.broker`
   - `infra.eventbus.stream` → `eventbus.stream`
   - `infra.eventbus.consumer` → `eventbus.consumer`
3. If you used `infra.eventbus*` blocks in `infra.yaml` (the wfctl IaC config): MOVE them to `app.yaml`. They're runtime modules, not IaC resources.
4. Add `broker_ref: <broker-module-name>` to each stream + consumer module config (point at the broker instance — same name you put on the broker module's `name:` field).
5. New: if you want zero NATS infrastructure, switch broker `provider: nats` → `provider: pgchannel` and add `broker_target: in_process` + `dsn: ${DATABASE_URL}` + `max_conns: 32` (sized for your consumer count: 2*N + 4 where N is consumer module count).
6. For pgchannel users: apply the 3 reference migrations from `providers/pgchannel/internal/testutil/schema.sql` to your Postgres (numbered per your project's migration convention).

## Sed-friendly rename

```bash
# Inside your project root:
find . -name '*.yaml' -type f -exec sed -i.bak \
    -e 's|infra\.eventbus\.consumer|eventbus.consumer|g' \
    -e 's|infra\.eventbus\.stream|eventbus.stream|g' \
    -e 's|infra\.eventbus|eventbus.broker|g' \
    {} +
# Review the .bak files, then `find . -name '*.bak' -delete`.
```

NOTE: order matters — replace `infra.eventbus.consumer` and `infra.eventbus.stream` BEFORE `infra.eventbus` to avoid eating the trailing path.

## Why the rename

The `infra.*` prefix is workflow's IaC convention. wfctl filters config blocks by it when running plan/apply. Eventbus modules are runtime connectivity + JetStream/Postgres state managers, NOT IaC. Marking them `infra.*` caused wfctl to try planning them as cloud resources (no plugin realized them → 8 errors at apply time). The `eventbus.*` name corrects the category error.

## Broker_ref required

Pre-v0.2.0, stream and consumer modules looked up their NATS connection by global registry first-broker-wins. v0.2.0 introduces a typed RuntimeBroker abstraction that supports multiple broker instances per process; each stream and consumer must declare which broker it binds to.

Configs with single broker can omit `broker_ref` and rely on the auto-fallback (warning logged if multiple brokers registered without explicit broker_ref).

## pgchannel provider

For low-traffic deployments, the new pgchannel provider eliminates the NATS broker entirely — it implements pub/sub atop Postgres LISTEN/NOTIFY + polling. Tradeoff: higher latency, lower throughput, but no broker infrastructure to provision. When traffic justifies NATS, swap `provider: pgchannel` → `provider: nats`; the call sites (step.eventbus.publish/consume/ack + trigger.eventbus.subscribe) remain unchanged.

Reference schema migrations live at `providers/pgchannel/internal/testutil/schema.sql`. Consumer projects ship these directly in their own migration pipeline.

## Legacy NATS helpers

`DefaultBusConn`, `GetOrDialNATSConn`, `Register/Get/UnregisterNATSConn` are deprecated but functional. They issue runtime warnings via godoc-style `// Deprecated:` comments. New code should use `module.LookupRuntime(brokerRef)` instead. Helpers slated for removal in v1.0.0.

## Typed publish configuration

`step.eventbus.publish` now advertises the strict `PublishConfig` protobuf
message rather than `google.protobuf.Empty`. Existing typed Go `PublishHandler`
requests and nil/explicit Empty-config RPC handles retain their original
`PublishRequest` input and `PublishResponse` output. Negotiating hosts use the
new config and allowlisted `PublishInput` projection; an empty config still
selects typed input mode with the same strict `PublishRequest` field types
(including base64-encoded bytes). Configured mode ignores unrelated Current
fields rather than attempting to decode them as publish arguments.

Author publish routing directly in YAML: `config.broker_ref` must reference the
broker module instance (not a stream name), alongside `subject`, `payload`,
optional `headers` and `correlation_id`. Remove the legacy `stream_name` field
from publish configs; it remains valid on consumer configuration only.
Unknown publish config keys are rejected, not silently translated. Configured
requests do not fill omitted fields from pipeline current data; set every
required routing field explicitly. Text payloads remain literal bytes and
structured payloads are JSON encoded. For exact large numbers, use JSON text.

The negotiated contract is qualified with Workflow host v0.86.0 (actual
plugin load and dispatch) and v0.91.0 (full Go/YAML broker tests); older
host support is not asserted. Go clients using the existing PublishHandler
or nil/Empty RPC creation retain the typed PublishRequest compatibility.


## Workflow v0.93.0 dependency adoption

This adoption changes the host Go dependency from v0.91.0 to v0.93.0
without changing Eventbus module, step, trigger, protobuf, or provider
configuration. Modular remains v1.13.7. The normal direct Go and authored
YAML contracts, the gRPC plugin bridge, and the pgchannel migration schema
do not require a code or configuration rewrite. The v0.86.0 minimum
engine compatibility is retained.

Workflow v0.92.0 updates SQLite to v1.64.0 (with matching libc v1.80.1);
v0.93.0 adds authored OpenAPI response-contract tooling. Eventbus does not
use Workflow's SQLite stores, SQL steps or legacy integration dispatcher
for broker execution. Downstream applications that also use Workflow's
SQLite stores should review the upstream
[SQLite driver migration](https://github.com/GoCodeAlone/workflow/blob/v0.93.0/docs/migrations/2026-12-24-sqlite-driver-1.64.md)
before rebuilding/deploying: newly effective shorthand DSN PRAGMAs and WAL
sidecars may matter to their persisted databases. Keep the application
dependency build-list consistent. When the new Eventbus release is published,
advance the ordinary plugin release/version and checksum pin; the Eventbus
schema and lock-file format do not change.
