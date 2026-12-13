<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logo-transparente.png">
    <source media="(prefers-color-scheme: light)" srcset="logo-white.png">
    <img src="logo-white.png" alt="MessageSmith Logo" width="340">
  </picture>
</p>

<p align="center">
  <strong>LOCAL KAFKA &amp; RABBITMQ FORGE — 100% Open-Source &amp; Local-First</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/License-MIT-10B981.svg" alt="License: MIT">
  <img src="https://img.shields.io/badge/Electron-33-06B6D4.svg" alt="Electron">
  <img src="https://img.shields.io/badge/React-19-3B82F6.svg" alt="React">
  <img src="https://img.shields.io/badge/100%25_Local-No_Docker_Required-8B5CF6.svg" alt="100% Local">
</p>

<p align="center">
  <a href="doc/arquitetura.md">🛠️ Arquitetura, Matriz de Requisitos & Roadmap</a> •
  ⚡ Sibling Apps:
  <a href="https://claudsan.github.io/hooksmith/"><strong>Hooksmith</strong></a> •
  <a href="https://claudsan.github.io/loadsmith/"><strong>LoadSmith</strong></a>
</p>

---

## 📌 O que é o MessageSmith?

**MessageSmith** é uma aplicação desktop nativa (Windows, macOS e Linux), **100% open-source** e **local-first**, construída com **Electron + React + TypeScript + Tailwind CSS** para operar e depurar **Apache Kafka** e **RabbitMQ** sem depender de Docker ou servidores web externos.

- **Segurança Nativa:** `contextIsolation: true`, `nodeIntegration: false`, `sandbox: true` e credenciais cifradas com `safeStorage` do Electron (com suporte a modo portátil).
- **Alta Vazão sem Travamentos:** `StreamManager` com batching IPC (50ms) e ring-buffer com backpressure.
- **Módulo Kafka:** Cluster/Brokers, Tópicos, Busca & Stream ao vivo, Produção em lote com tokens dinâmicos, Consumers & Reset de Offsets, ACLs, Schema Registry (Confluent, AWS Glue, TIBCO), Kafka Connect e ksqlDB.
- **Módulo RabbitMQ:** Safe Peek sem perda/reordenação, Busca & Agrupamento de DLQ, Replay com Throttling & Dry Run, Live Spy, Topologia visual e Health Report + Drain Forecast.

---

## 🚀 Desenvolvimento Local

```bash
npm install
npm run typecheck
npm run dev
```

### Build de Produção

```bash
npm run build
npm run dist
```

---

## 📄 Licença

Distribuído sob a licença **MIT**.
