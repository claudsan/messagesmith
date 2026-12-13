<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logo-transparente.png">
    <source media="(prefers-color-scheme: light)" srcset="logo-white.png">
    <img src="logo-white.png" alt="MessageSmith Logo" width="360">
  </picture>
</p>

<p align="center">
  <strong>Local Kafka &amp; RabbitMQ Forge — 100% Offline, Privacy-First Desktop Hub</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/License-MIT-10B981.svg" alt="License: MIT">
  <img src="https://img.shields.io/badge/Electron-33-06B6D4.svg" alt="Electron">
  <img src="https://img.shields.io/badge/React-19-3B82F6.svg" alt="React">
  <img src="https://img.shields.io/badge/100%25_Local-No_Docker_Required-8B5CF6.svg" alt="100% Local &amp; Offline">
  <img src="https://img.shields.io/badge/PRs-welcome-8B5CF6.svg" alt="PRs Welcome">
</p>

<p align="center">
  <a href="README.pt-BR.md">🇧🇷 Versão em Português</a> •
  <a href="README.md">🇺🇸 English Version</a> •
  <a href="README.es-ES.md">🇪🇸 Versión en Español</a> •
  ⚡ Sibling Apps:
  <a href="https://claudsan.github.io/hooksmith/"><strong>Hooksmith</strong></a> •
  <a href="https://claudsan.github.io/loadsmith/"><strong>LoadSmith</strong></a>
</p>

---

## ☕ The Origin: Built by Devs, for Devs

If you work with event-driven architectures, microservices, or distributed systems, you already know the daily pain of debugging **Apache Kafka** and **RabbitMQ** side by side:

- **The Split-Tool Tax:** One heavy Java desktop client (or Docker-only web UI) just to inspect Kafka topics, another browser tab for the RabbitMQ Management Console, and a terminal full of `kafka-console-consumer.sh` or `rabbitmqadmin` one-liners.
- **The Docker & Web Server Overhead:** Most modern messaging UIs force you to spin up extra Docker containers, configure JVM flags, or expose local web servers just to peek at a dead-letter queue or reset a consumer offset.
- **The Blindness in Production Debugging:** In RabbitMQ, inspecting a message the wrong way can accidentally `ack` and lose it or reorder the queue. In Kafka, reading high-throughput topics can freeze fragile UIs or expose sensitive customer fields (`CPF`, tokens, passwords) in plain sight.
- **The Missing Unified Forge:** Why shouldn't a single, ultra-fast native desktop app handle **both** Kafka and RabbitMQ cleanly, securely, and offline-first?

**MessageSmith was born from this exact frustration.**

We wanted a native, instant, **100% open-source** desktop forge where you switch between **Apache Kafka** and **RabbitMQ** in a single click — keeping all credentials encrypted locally with OS-level `safeStorage`, streaming high-volume messages without freezing the UI, and giving developers real debugging superpowers.

---

## 📌 What is MessageSmith?

**MessageSmith** is a native desktop application (Windows, macOS, and Linux) built with **Electron, React 19, TypeScript, and Tailwind CSS** to operate, inspect, and debug **Apache Kafka** and **RabbitMQ** completely **local-first** — no Docker required, no external web servers, no accounts, and zero telemetry.

---

## 🚀 Key Capabilities

### 📡 Apache Kafka Forge
- **Multi-Broker & Security:** Connect to local, self-managed, or cloud clusters (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` with `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` and PEM certificates).
- **Cluster Overview & Brokers:** At-a-glance summary (brokers, active controller, topics, partitions, URP, in-sync replicas, enabled features, sanitized config JSON) plus **Brokers Overview** with `Log Dirs` and live dynamic `Settings` editing.
- **Topics & Messages:** Create, clone, clear (*Empty Topic*), recreate, favorite, and delete topics; search messages with `RAW`/`JSON`/`HEX` formatting, **JSON Data Masking** (`redact`, `hash_sha256`, `partial_mask`), `.jsonl` dump export, and **Live Tail** with optional sound alerts.
- **Advanced Producer:** Explicit partition selection, custom headers, real `null` keys, **Edit & Replay** from captured messages, batch generation up to **500,000 messages**, and dynamic tokens (`{{uuid}}`, `{{counter}}`, `{{now}}`, `{{timestamp}}`, `{{int:min:max}}`).
- **Consumers, ACLs, Schema Registry, Connect & ksqlDB:** Monitor lag, reset offsets (`earliest`, `latest`, specific offset), delete consumer groups, manage ACLs, register/inspect/delete schemas (`AVRO`, `JSON`, `PROTOBUF3`), pause/resume/restart Kafka Connect connectors, and run ksqlDB queries.

### 🐇 RabbitMQ Forge
- **Queue Management & Safe Peek:** Create (`classic`, `quorum`, `stream`), purge, and delete queues; inspect messages safely (`ack_requeue_true`) without loss or reordering, filtered by text, regex, or header key.
- **Direct Message Publisher:** Publish messages directly to any queue or custom exchange/routing key via AMQP ConfirmChannel.
- **DLQ Grouping & Throttled Replay:** Group dead-letter messages by `x-death` reason/origin/routing key and replay them with configurable rate throttling (`msg/s`), **Dry Run** simulation, and optional `x-death` header stripping.
- **Live Spy & Visual Topology:** Non-destructive live queue spy, interactive **SVG Topology Graph** (exchanges, bindings, queues), and forms to create new exchanges and bindings.
- **Health Report & Drain Forecast:** Automatic severity diagnostics (`NO_CONSUMERS`, `BACKLOG_GROWING`, `DLQ_ACCUMULATION`, `HIGH_UNACKED`, memory/disk alarms) and queue drain-time estimation.

### 🛡️ Desktop Utilities & Automation
- **Multi-Theme & Native UX:** **Dark Forge** and **Light Forge** themes matching the brand logos, adjustable UI font size (`A-` / `A+`), virtualized message lists (`@tanstack/react-virtual`), and portable mode (`portable.flag`).
- **Local Network Diagnostics & Loopback API:** Built-in DNS/TCP/TLS `host:port` tester, local Event/Health Log, and a loopback-only automation server (`127.0.0.1:47821`) with a lightweight CLI (`scripts/messagesmith-cli.mjs`).

---

## 📖 Quick Start (Local Development)

```bash
npm install
npm test
npm run typecheck
npm run dev
```

### Production Build & Packaging

```bash
npm run build
npm run pack
```

### Local Automation CLI

With MessageSmith running locally, you can query your brokers from any terminal or local agent:

```bash
npm run cli -- health
npm run cli -- brokers
npm run cli -- kafka-topics <brokerId>
npm run cli -- rabbit-queues <brokerId>
npm run cli -- rabbit-health <brokerId>
```

---

## ⌨️ Keyboard Shortcuts

| Shortcut | Action |
| :--- | :--- |
| <kbd>Ctrl</kbd> + <kbd>+</kbd> | Increase UI font size |
| <kbd>Ctrl</kbd> + <kbd>-</kbd> | Decrease UI font size |
| <kbd>Ctrl</kbd> + <kbd>0</kbd> | Reset UI font size to `15px` |

---

## 🔒 Privacy & Local Storage

MessageSmith is **100% local-first**:
- Credentials, passphrases, and secrets are encrypted on disk using Electron's `safeStorage` API.
- Profiles and preferences are stored locally in your OS user data directory (or alongside the executable when `portable.flag` is present).
- Zero telemetry, zero cloud relays, and loopback-only (`127.0.0.1`) automation.

---

## 🤝 100% Open Source — Contribute to MessageSmith!

**MessageSmith is 100% Open Source (MIT License)** and built by developers, for developers. Everyone is welcome to contribute:

- 🍴 **Submit a Pull Request:** Help add `OAUTHBEARER` / `AWS_MSK_IAM` / `GSSAPI` auth, AWS Glue / TIBCO registries, or RabbitMQ Firehose streaming.
- 💡 **Suggest Ideas & Report Bugs:** Open an issue to share feedback or request new features.
- ⭐ **Support the Project:** If MessageSmith saves you time debugging Kafka and RabbitMQ, give the repository a star!

---

## 📄 License

MessageSmith is distributed under the [MIT License](LICENSE).
