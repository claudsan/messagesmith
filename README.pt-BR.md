<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logo-transparente.png">
    <source media="(prefers-color-scheme: light)" srcset="logo-white.png">
    <img src="logo-white.png" alt="MessageSmith Logo" width="360">
  </picture>
</p>

<p align="center">
  <strong>Forja Local para Kafka &amp; RabbitMQ — 100% Offline, Privacy-First Desktop Hub</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/License-MIT-10B981.svg" alt="License: MIT">
  <img src="https://img.shields.io/badge/Electron-33-06B6D4.svg" alt="Electron">
  <img src="https://img.shields.io/badge/React-19-3B82F6.svg" alt="React">
  <img src="https://img.shields.io/badge/100%25_Local-Sem_Docker-8B5CF6.svg" alt="100% Local &amp; Offline">
  <img src="https://img.shields.io/badge/PRs-welcome-8B5CF6.svg" alt="PRs Welcome">
</p>

<p align="center">
  <a href="README.pt-BR.md">🇧🇷 Versão em Português</a> •
  <a href="README.md">🇺🇸 English Version</a> •
  <a href="README.es-ES.md">🇪🇸 Versión en Español</a> •
  ⚡ Apps Irmãos:
  <a href="https://claudsan.github.io/hooksmith/"><strong>Hooksmith</strong></a> •
  <a href="https://claudsan.github.io/loadsmith/"><strong>LoadSmith</strong></a>
</p>

---

## ☕ A Origem: Feito por Devs, para Devs

Se você trabalha com arquiteturas orientadas a eventos, microsserviços ou sistemas distribuídos, já conhece a dor diária de depurar **Apache Kafka** e **RabbitMQ** lado a lado:

- **O Imposto das Ferramentas Divididas:** Um cliente Java pesado (ou UI web que exige Docker) só para inspecionar tópicos Kafka, outra aba no navegador para o RabbitMQ Management Console e um terminal cheio de scripts descartáveis com `kafka-console-consumer.sh` ou `rabbitmqadmin`.
- **A Sobrecarga de Docker e Servidores Web:** A maioria das interfaces modernas de mensageria obriga você a subir containers extras, configurar flags de JVM ou expor servidores web locais apenas para espiar uma *dead-letter queue* ou resetar o offset de um consumer.
- **A Cegueira na Depuração:** No RabbitMQ, inspecionar uma mensagem do jeito errado pode dar `ack` acidentalmente e perder a mensagem ou reordenar a fila. No Kafka, ler tópicos com alta vazão pode travar interfaces frágeis ou expor dados sensíveis (`CPF`, tokens, senhas) em texto puro.
- **A Falta de uma Forja Unificada:** Por que não ter uma única aplicação desktop nativa e ultrarrápida que atenda **ambos** — Kafka e RabbitMQ — de forma limpa, segura e local-first?

**O MessageSmith nasceu exatamente dessa frustração.**

Queríamos uma forja desktop nativa, instantânea e **100% open-source** onde você alterna entre **Apache Kafka** e **RabbitMQ** com um único clique — mantendo todas as credenciais cifradas localmente com o `safeStorage` do sistema operacional, fazendo streaming em alta carga sem travar a UI e oferecendo poder real de debugging.

---

## 📌 O que é o MessageSmith?

**MessageSmith** é uma aplicação desktop nativa (Windows, macOS e Linux) construída com **Electron, React 19, TypeScript e Tailwind CSS** para operar, inspecionar e depurar **Apache Kafka** e **RabbitMQ** de forma totalmente **local-first** — sem depender de Docker, sem servidores web externos, sem contas e com zero telemetria.

---

## 🚀 Principais Recursos

### 📡 Módulo Apache Kafka
- **Multi-Broker & Segurança:** Conexão a clusters locais, self-managed ou cloud (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` com `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` e certificados PEM).
- **Cluster Overview & Brokers:** Visão geral completa (brokers, active controller, tópicos, partições, URP, in-sync replicas, features habilitadas e JSON de configuração sanitizado) + **Brokers Overview** com `Log Dirs` e edição dinâmica de `Settings` em tempo real.
- **Tópicos & Mensagens:** Criar, clonar, limpar (*Empty Topic*), recriar, favoritar e excluir tópicos; busca com visualização `RAW`/`JSON`/`HEX`, **Data Masking JSON** (`redact`, `hash_sha256`, `partial_mask`), exportação de dump `.jsonl` e **Live Tail** com alerta sonoro opcional.
- **Produtor Avançado:** Escolha explícita de partição, headers customizados, envio de `null` real, **Editar & Reenviar** a partir de mensagens capturadas, geração em lote de até **500.000 mensagens** e tokens dinâmicos (`{{uuid}}`, `{{counter}}`, `{{now}}`, `{{timestamp}}`, `{{int:min:max}}`).
- **Consumers, ACLs, Schema Registry, Connect & ksqlDB:** Monitorar lag, resetar offsets (`earliest`, `latest`, offset específico), excluir consumer groups, gerenciar ACLs, registrar/inspecionar/excluir schemas (`AVRO`, `JSON`, `PROTOBUF3`), pausar/retomar/reiniciar conectores do Kafka Connect e executar consultas ksqlDB.

### 🐇 Módulo RabbitMQ
- **Filas & Safe Peek:** Criar (`classic`, `quorum`, `stream`), esvaziar (*Purge*) e excluir filas; inspecionar mensagens com segurança (`ack_requeue_true`) sem perda ou reordenação, com filtros por texto, regex e header key.
- **Publicação Direta de Mensagens:** Enviar mensagens diretamente para qualquer fila ou para um `exchange` e `routing key` customizados via AMQP `ConfirmChannel`.
- **Agrupamento de DLQ & Replay com Throttling:** Agrupar dead-letters por motivo/origem/routing key (`x-death`) e reenviar lotes com controle de taxa (`msg/s`), simulação **Dry Run** e remoção opcional de headers `x-death`.
- **Live Spy & Topologia Visual:** Espionagem não-destrutiva ao vivo, **Grafo SVG de Topologia** (exchanges, bindings e filas) e formulários para criar exchanges e bindings.
- **Health Report & Drain Forecast:** Diagnóstico automático por severidade (`NO_CONSUMERS`, `BACKLOG_GROWING`, `DLQ_ACCUMULATION`, `HIGH_UNACKED`, alarmes de memória/disco) e previsão de tempo para esvaziar filas.

### 🛡️ Utilitários Desktop & Automação
- **Multi-Tema & UX Nativa:** Temas **Dark Forge** e **Light Forge** alinhados às logos, fonte ajustável (`A-` / `A+`), listas virtualizadas (`@tanstack/react-virtual`) e modo portátil (`portable.flag`).
- **Diagnóstico de Rede & API Loopback:** Testador integrado DNS/TCP/TLS (`host:port`), Event/Health Log local e servidor de automação restrito a loopback (`127.0.0.1:47821`) com CLI leve (`scripts/messagesmith-cli.mjs`).

---

## 📖 Início Rápido (Desenvolvimento Local)

```bash
npm install
npm test
npm run typecheck
npm run dev
```

### Build de Produção & Empacotamento

```bash
npm run build
npm run pack
```

### CLI Local de Automação

Com o MessageSmith aberto localmente, você pode consultar seus brokers via terminal ou agentes locais:

```bash
npm run cli -- health
npm run cli -- brokers
npm run cli -- kafka-topics <brokerId>
npm run cli -- rabbit-queues <brokerId>
npm run cli -- rabbit-health <brokerId>
```

---

## ⌨️ Atalhos de Teclado

| Atalho | Ação |
| :--- | :--- |
| <kbd>Ctrl</kbd> + <kbd>+</kbd> | Aumentar fonte da interface |
| <kbd>Ctrl</kbd> + <kbd>-</kbd> | Diminuir fonte da interface |
| <kbd>Ctrl</kbd> + <kbd>0</kbd> | Resetar fonte para `15px` |

---

## 🔒 Privacidade & Armazenamento Local

O MessageSmith é **100% local-first**:
- Credenciais, passphrases e segredos são cifrados em disco usando a API `safeStorage` do Electron.
- Perfis e preferências ficam salvos localmente no diretório de dados do sistema (ou ao lado do executável quando `portable.flag` estiver presente).
- Zero telemetria, zero serviços em nuvem e automação restrita a `127.0.0.1`.

---

## 🤝 100% Open Source — Contribua com o MessageSmith!

O **MessageSmith é 100% Open Source (Licença MIT)** e feito por desenvolvedores, para desenvolvedores. Toda contribuição é bem-vinda:

- 🍴 **Envie um Pull Request:** Ajude a expandir suporte a `OAUTHBEARER` / `AWS_MSK_IAM` / `GSSAPI`, registries AWS Glue / TIBCO ou streaming Firehose no RabbitMQ.
- 💡 **Sugira Ideias & Reporte Bugs:** Abra uma issue para compartilhar feedback ou pedir novos recursos.
- ⭐ **Apoie o Projeto:** Se o MessageSmith economiza seu tempo depurando Kafka e RabbitMQ, deixe uma estrela no repositório!

---

## 📄 Licença

O MessageSmith é distribuído sob a [Licença MIT](LICENSE).
