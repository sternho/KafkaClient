# KafkaClient

A portable Kafka GUI for Windows. It is a single `kafkaclient.exe`: no installer, no Java, no runtime.
Double-click it and the UI opens in your browser.

一個 portable 嘅 Kafka 管理工具：只得一個 `.exe`，唔使安裝，double-click 就會喺瀏覽器打開 UI。

## Features (Phase 1)

| Area | What you can do |
|---|---|
| **Clusters** | Save several connection profiles (add, edit, duplicate, delete), test a connection, and mark a cluster read-only. |
| **Security** | PLAINTEXT, SSL / mTLS, SASL_PLAINTEXT and SASL_SSL with PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512. Passwords and keys are encrypted with Windows DPAPI. |
| **Overview** | Brokers, the controller, an estimated Kafka version, topic and partition counts, under-replicated and offline partitions. |
| **Topics** | Search the topic list; create, delete or empty a topic; add partitions. See each partition's leader, replicas, ISR and offsets. View and edit topic configs. |
| **Messages** | Start from the latest N, the beginning, new messages only (live), an offset, or a date and time. An optional end time and a partition choice narrow the range. |
| **Search / filter** | Free-text search, or filter on key, value or headers: contains, equals, regex, a JSON field (e.g. `user.id`), exists. Combine filters with AND or OR. |
| **Formats** | Show keys and values as auto, string, JSON (pretty-printed), hex, base64, int32 or int64. The Confluent Schema Registry schema id is detected. |
| **Export** | Save the results as JSON or CSV, or copy one message. |
| **Produce** | Set the key, value, headers and partition, and send N copies. Placeholders `{{i}}`, `{{uuid}}`, `{{now}}` and `{{random}}` are replaced in each copy. Messages can be saved as templates. |
| **Consumer groups** | Each group's state, members and lag per partition. Reset offsets to earliest, latest, an offset, a time, or shift by N, with a preview first. Delete a group. |

### How message search works

Kafka has no server-side filtering, so every message in the chosen range still has to be downloaded.
The filtering runs inside `kafkaclient.exe`, and only the matches are sent to the browser, so memory use and the browser stay light.
The cost is network and time, not CPU. A filter on tens of thousands of messages finishes in seconds.
To search a large topic quickly:

- Narrow the time range with **Date / time** and **Until**.
- Pick specific **Partitions**.
- For an exact key, tick “scan only the key's partition”. This is only correct for producers that use the Java client's default partitioner (murmur2).
- Set “Stop after scanning N messages” as a safety limit.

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
go run ./cmd/fakekafka             # brokers on 127.0.0.1:19092-19094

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
internal/kafka          franz-go wrappers: admin, consume/filter, produce, groups
internal/server         REST API (+ NDJSON streaming for consume)
web/                    embeds the built frontend (web/dist) into the exe
frontend/               React + TypeScript + Vite UI
cmd/fakekafka           in-memory Kafka for development
```

### Security notes
- The server listens only on `127.0.0.1`.
- Every API call needs a random token that is created at each launch and passed to the browser in the URL fragment. Other websites cannot call the API.
- The `Host` header is checked, which blocks DNS rebinding.

## Roadmap (Phase 2)
Schema Registry (Avro / Protobuf / JSON Schema), ACLs, broker configs, AWS MSK IAM and OAUTHBEARER, several clusters in tabs, and dark mode.
