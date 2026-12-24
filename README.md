# KafkaClient

A portable, native Kafka GUI for Windows. It is a single `kafkaclient.exe` with its own window: no installer, no browser, no Java, no runtime.

一個 portable 嘅 Kafka 管理工具：只得一個 `.exe`，原生 Windows 視窗，唔使安裝，double-click 就用得。

Written in Rust: the UI is [egui](https://github.com/emilk/egui) (drawn by the app itself, no WebView) and the Kafka client is built on the [kafka-protocol](https://crates.io/crates/kafka-protocol) crate, so no C Kafka library is involved.

## Features

| Area | What you can do |
|---|---|
| **Clusters** | Save several connection profiles (add, edit, duplicate, delete) and test a connection. New clusters start read-only; you can also set a read-speed cap. Each cluster can have a color. |
| **Security** | PLAINTEXT, SSL / mTLS, SASL_PLAINTEXT and SASL_SSL with PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, **OAUTHBEARER** (a fixed token, or the OAuth 2 client credentials flow with SASL extensions) and **AWS_MSK_IAM** (environment variables, `~/.aws` profiles incl. SSO and `credential_process`, or access keys). Without a CA certificate the Windows certificate store is trusted. Every password, token and key is encrypted with Windows DPAPI. |
| **Overview** | Brokers, the controller, an estimated Kafka version, topic and partition counts, under-replicated and offline partitions. |
| **Topics** | Search and sort the topic list; create, delete or empty a topic; add partitions. The list's **Consumers** column counts the consumer groups reading each topic; click the arrow next to a topic to expand it in place and see the topic's start and end offset per partition and, for every group, the committed offset it has reached on each partition, its lag and the client reading it. See each partition's leader, replicas, ISR, offsets and size, refreshed automatically. The Consumers tab shows which consumer groups and clients read the topic, how many messages each group has consumed, and its lag. View and edit topic configs. |
| **Messages** | Start from the latest N per partition, the beginning, new messages only (live), an offset, or a date and time; optionally keep following. An end time and a partition choice narrow the range. |
| **Search / filter** | Free-text search, or filter on key, value or headers: contains, equals, regex, a JSON field (e.g. `user.id`), exists. Combine filters with AND or OR. **A search must have a date/time range (From and Until)**, so a whole topic is never scanned. |
| **Formats** | Show keys and values as auto, Schema Registry, string, JSON (pretty-printed), hex, base64, int32 or int64. With a Schema Registry, **Avro, Protobuf and JSON Schema** messages are decoded to JSON automatically (including schema references), so they can be searched and filtered like JSON. Chinese, Japanese and Korean text is shown with the Windows fonts. |
| **Export** | Save the results as JSON or CSV (Excel-friendly UTF-8), or copy one message. |
| **Produce** | Set the key, value, headers and partition, and send N copies. Placeholders `{{i}}`, `{{uuid}}`, `{{now}}` and `{{random}}` are replaced in each copy. Keys are hashed with murmur2 like the Java client. Messages can be saved as templates. |
| **Schema Registry** | Browse subjects, versions and references; compare two versions (diff); set compatibility; register a new version after a compatibility check; delete a subject or version. Produce with a registered schema: write JSON and it is serialized to Avro / Protobuf / JSON Schema. The app never registers a schema on its own. |
| **ACLs** | List and search every ACL; add an ACL (principal, resource, literal or prefixed pattern, operation, allow / deny, host); delete one ACL exactly. |
| **Broker configs** | Each broker's configuration, with search and a non-default filter. Read-only on purpose: broker settings affect every client. |
| **Consumer groups** | Each group's state, members and lag per partition. Reset offsets to earliest, latest, an offset, a time, or shift by N, with a preview first. Delete a group. |
| **Multiple clusters** | Open clusters in tabs; each tab remembers its page and results while you switch. |
| **Dark mode** | Light, dark, or follow Windows. |

### How message search works

Kafka has no server-side filtering, so every message in the chosen range still has to be downloaded.
The filtering runs inside `kafkaclient.exe` and only the matches are kept, so memory use stays low.
The cost is network and time, not CPU. A filter on tens of thousands of messages finishes in seconds.
Every search must have a **From** and **Until** date/time; the app refuses a search without one.
The only exception is filtering *new* messages live (“New messages only”), which reads no history.
To search a large topic quickly:

- Keep the time range short (the quick buttons offer 15 min, 1 h, 24 h or 7 days).
- Pick specific **Partitions**.
- For an exact key, tick “Scan only the key's partition”. This is only correct for producers that use the Java client's default partitioner (murmur2).
- Set “Stop after scanning N messages” as a safety limit.

## Impact on the Kafka cluster

KafkaClient is designed so it can be pointed at a production cluster without disturbing it:

| Concern | What KafkaClient does |
|---|---|
| Consumer groups | Browsing and searching never join a consumer group: no rebalances, and no offset commits to `__consumer_offsets`. Real consumers are never affected. |
| Disk / network load | Reading is throttled per cluster. The default is **10 MB/s**, which you can set between 1 and 200. Each fetch is at most half a second of that rate, so even the first fetch is not a burst. |
| Unbounded searches | A search (any filter or search text) must have a From and Until date/time. |
| Forgotten windows | Each browse, search or live tail stops after **30 minutes**. Closing the topic tab or the window stops it at once. |
| Connections | At most **3** concurrent searches per cluster. Admin calls share a small pool of connections per cluster, and idle connections are closed. |
| Broker caches | Fetches are sessionless (no incremental fetch session), so they take no slot in the broker's fetch-session cache. |
| Accidental changes | New clusters start in **read-only mode**. Delete, empty, offset reset and similar actions need typed confirmation or a preview, and config edits are incremental (other configs are not touched). |
| Auto topic creation | Never: producing to or reading from a missing topic fails right away. |
| Schema Registry | Schemas by id are cached for the whole session, lookups of the same id are merged into one request, missing ids are remembered for a minute, and at most 4 connections are used. Producing N copies looks the subject up once. |
| Admin calls | Made when you open or refresh a page. The only polling is the open topic page's auto refresh (offsets and consumers every 5 s, only while it is on screen, can be turned off); nothing polls in the background. Lag for all groups is fetched in batches (one request per coordinator where the broker allows it). On clusters with more than 3,000 partitions the topic list skips the per-topic size (log dirs) lookup. The Consumers column needs one batched offset fetch and one group describe per coordinator for all topics together; an expanded topic is only queried when you expand it or press Refresh. |

### Client ID

Each installation generates its own Kafka `client.id` on first start, `kafkaclient-ui-` followed by 16 random hex digits (e.g. `kafkaclient-ui-6857b594277e2234`). It is saved in `config.yaml`, so it stays the same across restarts.
This means it cannot collide with the client id of any existing application, so it never shares their quotas, metrics or log lines.
If someone edits it to anything else, a new one is generated.
The current id is shown at the bottom of the **Clusters** page; give it to your Kafka admins if they want to identify this tool or set a quota for it.
The client also reports its software name as `kafkaclient-ui` (KIP-511).

## Usage

1. Download `kafkaclient-windows-amd64.exe` from the [Releases](../../releases) page or from the GitHub Actions artifacts, and put it in any folder. A USB stick works too.
2. Double-click it.
3. Click **+ Add cluster**, enter the bootstrap servers, then **Test connection** and **Save**.

The settings are saved in `config.yaml` in the same folder as the exe.
Passwords are encrypted with Windows DPAPI, so the file only works for the same Windows user on the same machine. Anywhere else you need to enter the password again.
A `config.yaml` from the earlier browser-based version keeps working.

Command-line options:

```
kafkaclient.exe --config D:\kc.yaml   # use another settings file
kafkaclient.exe --version
```

### Not sure about the connection settings? (Offset Explorer)
In Offset Explorer, right-click the connection → **Properties**:
- **Security** tab → Type gives the security protocol (Plaintext / SSL / SASL Plaintext / SASL SSL).
- **Advanced** tab → `sasl.mechanism` gives PLAIN or SCRAM-SHA-256/512.
- **JAAS Config** has the username and password.
  `Krb5LoginModule` means Kerberos, which is not supported yet.

## Development

Requirements: Rust (https://rustup.rs) with the MSVC toolchain (selected by `rust-toolchain.toml`) and the Visual Studio Build Tools ("Desktop development with C++").

```powershell
cargo run -- --config dev-config.yaml       # debug build with a console window for logs
cargo test                                  # unit tests (no Kafka needed)

# End-to-end tests against a real broker (they create and delete kc-test-* topics):
$env:KAFKA_TEST_BOOTSTRAP = "localhost:9092"; cargo test live_end_to_end -- --ignored --nocapture
# Put 300 sample messages (JSON, with Chinese text) into an existing topic kc-demo:
$env:KAFKA_TEST_BOOTSTRAP = "localhost:9092"; cargo test live_seed -- --ignored
```

Build the exe:

```powershell
powershell -ExecutionPolicy Bypass -File build.ps1   # → dist/kafkaclient.exe
```

Pushing a tag `v*` builds the exe and attaches it to a GitHub release.

### Layout

```
src/main.rs           entry point: options, window
src/config.rs         config.yaml (same format as before), profiles, templates
src/secret.rs         DPAPI secret encryption
src/kafka/            the Kafka client on kafka-protocol:
  conn.rs, client.rs    broker connections (TCP/TLS), ApiVersions, routing, metadata
  sasl.rs, aws.rs       PLAIN, SCRAM, OAUTHBEARER, AWS_MSK_IAM (SigV4, credential chain)
  admin.rs              overview, topics, offsets, configs, log dirs
  consume.rs, filter.rs throttled browse/search, filters
  produce.rs, codec.rs  produce, formats; groups.rs, acl.rs
src/schemareg/        Schema Registry client, Avro / Protobuf / JSON Schema codecs
src/ui/               the egui window: one module per page
```

## Not supported
Kerberos (GSSAPI), Kafka Connect, ksqlDB, editing broker configs, and assuming an AWS role from a profile (`role_arn`); use SSO, `credential_process` or access keys instead.
