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
  <img src="https://img.shields.io/badge/100%25_Local-Sin_Docker-8B5CF6.svg" alt="100% Local &amp; Offline">
  <img src="https://img.shields.io/badge/PRs-welcome-8B5CF6.svg" alt="PRs Welcome">
</p>

<p align="center">
  <a href="README.pt-BR.md">🇧🇷 Versão em Português</a> •
  <a href="README.md">🇺🇸 English Version</a> •
  <a href="README.es-ES.md">🇪🇸 Versión en Español</a> •
  ⚡ Apps Hermanas:
  <a href="https://claudsan.github.io/hooksmith/"><strong>Hooksmith</strong></a> •
  <a href="https://claudsan.github.io/loadsmith/"><strong>LoadSmith</strong></a>
</p>

---

## ☕ El Origen: Hecho por Devs, para Devs

Si trabajas con arquitecturas orientadas a eventos, microservicios o sistemas distribuidos, ya conoces la lucha diaria de depurar **Apache Kafka** y **RabbitMQ** al mismo tiempo:

- **El Impuesto de Herramientas Separadas:** Un cliente Java pesado (o una UI web que exige Docker) solo para inspeccionar tópicos de Kafka, otra pestaña del navegador para la consola de RabbitMQ y una terminal llena de comandos improvisados con `kafka-console-consumer.sh` o `rabbitmqadmin`.
- **La Sobrecarga de Docker y Servidores Web:** La mayoría de las herramientas modernas te obligan a levantar contenedores adicionales, ajustar flags de JVM o exponer servidores web locales solo para revisar una *dead-letter queue* o reiniciar un offset.
- **La Ceguera al Depurar:** En RabbitMQ, inspeccionar un mensaje de la forma incorrecta puede hacer `ack` por accidente y perderlo o desordenar la cola. En Kafka, leer tópicos con alto tráfico puede congelar interfaces frágiles o exponer datos sensibles (`DNI/CPF`, tokens, contraseñas) sin protección.
- **La Falta de una Forja Unificada:** ¿Por qué no tener una única aplicación de escritorio nativa y ultrarrápida que sirva tanto para **Kafka** como para **RabbitMQ**, de forma limpia, segura y *local-first*?

**MessageSmith nació exactamente de esta frustración.**

Queríamos una forja de escritorio nativa, instantánea y **100% open-source** donde puedas cambiar entre **Apache Kafka** y **RabbitMQ** con un solo clic — manteniendo todas las credenciales cifradas localmente con `safeStorage` del sistema operativo, procesando streams de alto volumen sin bloquear la UI y ofreciendo herramientas reales de debugging.

---

## 📌 ¿Qué es MessageSmith?

**MessageSmith** es una aplicación de escritorio nativa (Windows, macOS y Linux) construida con **Electron, React 19, TypeScript y Tailwind CSS** para operar, inspeccionar y depurar **Apache Kafka** y **RabbitMQ** completamente **local-first** — sin Docker, sin servidores web externos, sin cuentas y con cero telemetría.

---

## 🚀 Capacidades Principales

### 📡 Módulo Apache Kafka
- **Multi-Broker y Seguridad:** Conexión a clústeres locales, self-managed o cloud (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` con `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` y certificados PEM).
- **Cluster Overview y Brokers:** Resumen completo (brokers, controlador activo, tópicos, particiones, URP, réplicas in-sync, funciones habilitadas y JSON de configuración sanitizado) + **Brokers Overview** con `Log Dirs` y edición dinámica de `Settings` en tiempo real.
- **Tópicos y Mensajes:** Crear, clonar, vaciar (*Empty Topic*), recrear, marcar como favoritos y eliminar tópicos; búsqueda con vista `RAW`/`JSON`/`HEX`, **Data Masking JSON** (`redact`, `hash_sha256`, `partial_mask`), exportación de dump `.jsonl` y **Live Tail** con alerta sonora opcional.
- **Productor Avanzado:** Selección explícita de partición, headers personalizados, envío de `null` real, **Editar y Reenviar** desde mensajes capturados, generación por lotes de hasta **500.000 mensajes** y tokens dinámicos (`{{uuid}}`, `{{counter}}`, `{{now}}`, `{{timestamp}}`, `{{int:min:max}}`).
- **Consumers, ACLs, Schema Registry, Connect y ksqlDB:** Monitorear lag, reiniciar offsets (`earliest`, `latest`, offset específico), eliminar consumer groups, gestionar ACLs, registrar/inspeccionar/eliminar schemas (`AVRO`, `JSON`, `PROTOBUF3`), pausar/reanudar/reiniciar conectores de Kafka Connect y ejecutar consultas ksqlDB.

### 🐇 Módulo RabbitMQ
- **Colas y Safe Peek:** Crear (`classic`, `quorum`, `stream`), vaciar (*Purge*) y eliminar colas; inspeccionar mensajes de forma segura (`ack_requeue_true`) sin pérdida ni reordenamiento, filtrando por texto, regex o header key.
- **Publicador Directo de Mensajes:** Publicar mensajes directamente a cualquier cola o a un `exchange` y `routing key` personalizados mediante AMQP `ConfirmChannel`.
- **Agrupación de DLQ y Replay con Throttling:** Agrupar mensajes dead-letter por motivo/origen/routing key (`x-death`) y reenviarlos con control de tasa (`msg/s`), simulación **Dry Run** y limpieza opcional de headers `x-death`.
- **Live Spy y Topología Visual:** Espionaje en vivo no destructivo, **Grafo SVG de Topología** (exchanges, bindings y colas) y formularios para crear exchanges y bindings.
- **Health Report y Drain Forecast:** Diagnóstico automático por severidad (`NO_CONSUMERS`, `BACKLOG_GROWING`, `DLQ_ACCUMULATION`, `HIGH_UNACKED`, alarmas de memoria/disco) y estimación del tiempo de vaciado de colas.

### 🛡️ Utilidades de Escritorio y Automatización
- **Multi-Tema y UX Nativa:** Temas **Dark Forge** y **Light Forge** alineados a los logos, tamaño de fuente ajustable (`A-` / `A+`), listas virtualizadas (`@tanstack/react-virtual`) y modo portátil (`portable.flag`).
- **Diagnóstico de Red y API Loopback:** Probador integrado DNS/TCP/TLS (`host:port`), Event/Health Log local y servidor de automatización limitado a loopback (`127.0.0.1:47821`) con CLI ligera (`scripts/messagesmith-cli.mjs`).

---

## 📖 Inicio Rápido (Desarrollo Local)

```bash
npm install
npm test
npm run typecheck
npm run dev
```

### Build de Producción y Empaquetado

```bash
npm run build
npm run pack
```

### CLI Local de Automatización

Con MessageSmith ejecutándose localmente, puedes consultar tus brokers desde cualquier terminal o agente local:

```bash
npm run cli -- health
npm run cli -- brokers
npm run cli -- kafka-topics <brokerId>
npm run cli -- rabbit-queues <brokerId>
npm run cli -- rabbit-health <brokerId>
```

---

## ⌨️ Atajos de Teclado

| Atajo | Acción |
| :--- | :--- |
| <kbd>Ctrl</kbd> + <kbd>+</kbd> | Aumentar tamaño de fuente de la interfaz |
| <kbd>Ctrl</kbd> + <kbd>-</kbd> | Reducir tamaño de fuente de la interfaz |
| <kbd>Ctrl</kbd> + <kbd>0</kbd> | Restablecer tamaño de fuente a `15px` |

---

## 🔒 Privacidad y Almacenamiento Local

MessageSmith es **100% local-first**:
- Credenciales, frases de paso y secretos se cifran en disco usando la API `safeStorage` de Electron.
- Los perfiles y preferencias se guardan localmente en el directorio de datos del sistema (o junto al ejecutable cuando existe `portable.flag`).
- Cero telemetría, cero relés en la nube y automatización limitada a `127.0.0.1`.

---

## 🤝 100% Open Source — ¡Contribuye a MessageSmith!

**MessageSmith es 100% Open Source (Licencia MIT)** y está hecho por desarrolladores, para desarrolladores. Toda contribución es bienvenida:

- 🍴 **Envía un Pull Request:** Ayuda a ampliar soporte para `OAUTHBEARER` / `AWS_MSK_IAM` / `GSSAPI`, registries AWS Glue / TIBCO o streaming Firehose en RabbitMQ.
- 💡 **Sugiere Ideas y Reporta Errores:** Abre un issue para compartir comentarios o solicitar nuevas funciones.
- ⭐ **Apoya el Proyecto:** Si MessageSmith te ahorra tiempo depurando Kafka y RabbitMQ, ¡dale una estrella al repositorio!

---

## 📄 Licencia

MessageSmith se distribuye bajo la [Licencia MIT](LICENSE).
