# KafkaClient

A portable Kafka GUI for Windows. It is a single `kafkaclient.exe`: no installer, no Java, no runtime.
Double-click it and the UI opens in your browser.

一個 portable 嘅 Kafka 管理工具：只得一個 `.exe`，唔使安裝，double-click 就會喺瀏覽器打開 UI。

## Features

| Area | What you can do |
|---|---|
| **Clusters** | Save several connection profiles (add, edit, duplicate, delete) and test a connection. New clusters start read-only; you can also set a read-speed cap. |
| **Security** | PLAINTEXT, SSL / mTLS, SASL_PLAINTEXT and SASL_SSL with PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, **OAUTHBEARER** (a fixed token, or the OAuth 2 client credentials flow with SASL extensions) and **AWS_MSK_IAM** (the AWS default credential chain incl. SSO profiles, or access keys). Every password, token and key is encrypted with Windows DPAPI. |
| **Overview** | Brokers, the controller, an estimated Kafka version, topic and partition counts, under-replicated and offline partitions. |
| **Topics** | Search the topic list; create, delete or empty a topic; add partitions. See each partition's leader, replicas, ISR and offsets. View and edit topic configs. |
| **Messages** | Start from the latest N, the beginning, new messages only (live), an offset, or a date and time. An optional end time and a partition choice narrow the range. |
| **Search / filter** | Free-text search, or filter on key, value or headers: contains, equals, regex, a JSON field (e.g. `user.id`), exists. Combine filters with AND or OR. **A search must have a date/time range (From and Until)**, so a whole topic is never scanned. |
| **Formats** | Show keys and values as auto, Schema Registry, string, JSON (pretty-printed), hex, base64, int32 or int64. With a Schema Registry, **Avro, Protobuf and JSON Schema** messages are decoded to JSON automatically (including schema references), so they can be searched and filtered like JSON. |
| **Export** | Save the results as JSON or CSV, or copy one message. |
| **Produce** | Set the key, value, headers and partition, and send N copies. Placeholders `{{i}}`, `{{uuid}}`, `{{now}}` and `{{random}}` are replaced in each copy. Messages can be saved as templates. |
| **Schema Registry** | Browse subjects, versions and references; compare two versions (diff); set compatibility; register a new version after a compatibility check; delete a subject or version. Produce with a registered schema: write JSON and it is serialized to Avro / Protobuf / JSON Schema. The app never registers a schema on its own. |
| **ACLs** | List and search every ACL; add an ACL (principal, resource, literal or prefixed pattern, operation, allow / deny, host); delete one ACL exactly. |
| **Broker configs** | Each broker's configuration, with search and a non-default filter. Read-only on purpose: broker settings affect every client. |
| **Multiple clusters** | Open clusters in tabs; each tab remembers its page, and search results stay while you switch. |
| **Dark mode** | Light, dark, or follow Windows. |
| **Consumer groups** | Each group's state, members and lag per partition. Reset offsets to earliest, latest, an offset, a time, or shift by N, with a preview first. Delete a group. |

### How message search works

Kafka has no server-side filtering, so every message in the chosen range still has to be downloaded.
The filtering runs inside `kafkaclient.exe`, and only the matches are sent to the browser, so memory use and the browser stay light.
The cost is network and time, not CPU. A filter on tens of thousands of messages finishes in seconds.
Every search must have a **From** and **Until** date/time; the app and the server both refuse a search without one.
The only exception is filtering *new* messages live (“New messages only”), which reads no history.
To search a large topic quickly:

- Keep the time range short (the quick buttons offer 15 min, 1 h or 24 h).
- Pick specific **Partitions**.
- For an exact key, tick “scan only the key's partition”. This is only correct for producers that use the Java client's default partitioner (murmur2).
- Set “Stop after scanning N messages” as a safety limit.

## Impact on the Kafka cluster

KafkaClient is designed so it can be pointed at a production cluster without disturbing it:

| Concern | What KafkaClient does |
|---|---|
| Consumer groups | Browsing and searching never join a consumer group: no rebalances, and no offset commits to `__consumer_offsets`. Real consumers are never affected. |
| Disk / network load | Reading is throttled per cluster. The default is **10 MB/s**, which you can set between 1 and 200. Each fetch is at most half a second of that rate, so even the first fetch is not a burst. |
| Unbounded searches | A search (any filter or search text) must have a From and Until date/time; the server rejects any other search. |
| Forgotten tabs | Each browse, search or live tail stops after **30 minutes**. Closing the browser tab stops it at once. |
| Connections | At most **3** concurrent searches per cluster. Admin calls share one cached client per cluster, and idle connections are closed. |
| Broker caches | Consumers use no incremental fetch session, so they take no slot in the broker's fetch-session cache. |
| Accidental changes | New clusters start in **read-only mode**. Produce, delete, purge, offset reset and config changes need typed confirmation or a preview, and config edits are incremental (other configs are not touched). |
| Auto topic creation | Never: producing to or reading from a missing topic fails right away. |
| Schema Registry | Schemas by id are cached for the whole session, lookups of the same id are merged into one request, missing ids are remembered for a minute, and at most 4 connections are used. Producing N copies looks the subject up once. |
| Admin calls | Only made when you open or refresh a page; nothing polls in the background. Lag for all groups is fetched in batches (one request per coordinator). On clusters with more than 3,000 partitions the topic list skips the per-topic size (log dirs) lookup. |

### Client ID

Each installation generates its own Kafka `client.id` on first start, `kafkaclient-ui-` followed by 16 random hex digits (e.g. `kafkaclient-ui-6857b594277e2234`). It is saved in `config.yaml`, so it stays the same across restarts.
This means it cannot collide with the client id of any existing application, so it never shares their quotas, metrics or log lines.
If someone edits it to anything else, a new one is generated.
The current id is shown at the bottom of the **Clusters** page; give it to your Kafka admins if they want to identify this tool or set a quota for it.
The client also reports its software name as `kafkaclient-ui` (KIP-511).

## Usage

1. Download `kafkaclient-windows-amd64.exe` from the [Releases](../../releases) page or from the GitHub Actions artifacts, and put it in any folder. A USB stick works too.
2. Double-click it. A console window appears and your default browser opens the UI.
   Closing the console window quits the app.
3. Click **+ Add cluster**, enter the bootstrap servers, then **Test connection** and **Save**.

The settings are saved in `config.yaml` in the same folder as the exe.
Passwords are encrypted with Windows DPAPI, so the file only works for the same Windows user on the same machine. Anywhere else you need to enter the password again.

Command-line options:

```
kafkaclient.exe --port 9871        # port (default 9871; a free port is used if it is busy)
kafkaclient.exe --config D:\kc.yaml
kafkaclient.exe --no-browser
```

### Not sure about the connection settings? (Offset Explorer)
In Offset Explorer, right-click the connection → **Properties**:
- **Security** tab → Type gives the security protocol (Plaintext / SSL / SASL Plaintext / SASL SSL).
- **Advanced** tab → `sasl.mechanism` gives PLAIN or SCRAM-SHA-256/512.
- **JAAS Config** has the username and password.
  `Krb5LoginModule` means Kerberos, which is not supported yet.

## Development

Requirements: Go 1.26+ and Node.js 22+.

```bash
# 1. Start an in-memory Kafka with sample data (orders, audit-log, payments, a lagging group)
#    and a fake Schema Registry with Avro / Protobuf / JSON Schema topics
go run ./cmd/fakekafka             # brokers on 127.0.0.1:19092-19094, registry on http://127.0.0.1:18081

# 2. Backend (API on :9871)
go run . --config dev-config.yaml

# 3. Frontend dev server with hot reload (proxies /api to :9871)
cd frontend && npm install && npm run dev
# Open the link printed by step 2 once (to store the token), then use http://localhost:5173
```

Tests: `go test ./...` (uses franz-go's `kfake` in-memory cluster, no Docker needed).

Build the Windows exe:

```bash
./build.sh             # Linux/macOS → dist/kafkaclient-windows-{amd64,arm64}.exe
```
```powershell
powershell -ExecutionPolicy Bypass -File build.ps1   # Windows → dist/kafkaclient.exe
```

Pushing a tag `v*` builds the exes and attaches them to a GitHub release.

### Layout

```
main.go                 entry point: local HTTP server + open browser
internal/config         config.yaml, DPAPI secret encryption
internal/kafka          franz-go wrappers: admin, consume/filter, produce, groups, ACLs, SASL
internal/schemareg      Schema Registry client + Avro / Protobuf / JSON Schema serializers
internal/server         REST API (+ NDJSON streaming for consume)
web/                    embeds the built frontend (web/dist) into the exe
frontend/               React + TypeScript + Vite UI
cmd/fakekafka           in-memory Kafka for development
```

### Security notes
- The server listens only on `127.0.0.1`.
- Every API call needs a random token that is created at each launch and passed to the browser in the URL fragment. Other websites cannot call the API.
- The `Host` header is checked, which blocks DNS rebinding.

## Not supported
Kerberos (GSSAPI), Kafka Connect, ksqlDB, and editing broker configs.
