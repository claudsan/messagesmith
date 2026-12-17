const I18N = {
  en: {
    'nav.story': 'The Origin',
    'nav.screens': 'Screenshots',
    'nav.features': 'Features',
    'nav.family': '⚡ Smith Family',
    'nav.quickstart': 'Quick Start',
    'nav.download': '⬇ Download',
    'hero.badge': '100% OPEN SOURCE • LOCAL-FIRST • FROM DEV TO DEV',
    'hero.title': 'One native workbench for <span class="accent">Kafka &amp; RabbitMQ</span>. No more juggling four tools at 2 a.m.',
    'hero.subtitle':
      'Inspect topics and queues, peek messages without losing them, replay dead-letters with a dry run and see your topology — in a single desktop app that runs on your machine and keeps your credentials there.',
    'hero.ctaDownload': '⬇ Download v0.1.0',
    'hero.ctaStart': 'Get Started Locally',
    'hero.ctaStory': '☕ Read how it was born',
    'car.eyebrow': '📸 REAL APPLICATION INTERFACE',
    'car.t1': 'Topics & Messages',
    'car.t2': 'Cluster Overview',
    'car.t3': 'Brokers Overview',
    'car.t4': 'Consumers & Lag',
    'car.t5': 'Schema Registry',
    'car.t6': 'Safe Peek & Publish',
    'car.t7': 'DLQ Replay',
    'car.t8': 'Topology Graph',
    'car.t9': 'Health & Drain Forecast',
    'car.t10': 'Light Forge',
    'car.d1': '<strong>1. Topics & Messages (Kafka):</strong> Virtualized table with resizable columns, JSON formatting, Data Masking and batch producer with dynamic tokens.',
    'car.d2': '<strong>2. Cluster Overview:</strong> Instant summary of brokers, active controller, topics, partitions, URP, enabled features and cluster configuration.',
    'car.d3': '<strong>3. Brokers Overview:</strong> Status, in-sync/out-of-sync replicas, storage log dirs and real-time dynamic broker settings.',
    'car.d4': '<strong>4. Consumers & Offsets:</strong> Inspect consumer groups, partition lag and reset offsets by earliest, latest, timestamp or offset.',
    'car.d5': '<strong>5. Schema Registry:</strong> Browse Avro, JSON Schema and Protobuf subjects, inspect versions and adjust compatibility rules.',
    'car.d6': '<strong>6. Safe Peek & Publish (RabbitMQ):</strong> Inspect queues without losing or reordering messages (ack_requeue_true) and publish directly from the workbench.',
    'car.d7': '<strong>7. Search & DLQ Replay:</strong> Group dead-letters by x-death reason, simulate with Dry Run and replay with rate limiting.',
    'car.d8': '<strong>8. Topology & Bindings:</strong> Interactive SVG graph mapping exchanges, routing keys, queues and DLX links.',
    'car.d9': '<strong>9. Health & Drain Forecast:</strong> Automatic alerts for growing backlogs or stalled queues, plus real-time drain ETA.',
    'car.d10': '<strong>10. Light Forge Theme:</strong> High-contrast light theme and adjustable font size, keeping every panel edge-to-edge.',
    'story.eyebrow': '☕ FROM DEV TO DEV',
    'story.title': 'Born at 2 a.m., in front of a dead-letter queue with 300,000 messages',
    'story.desc':
      "MessageSmith wasn't born in a planning meeting. It was born on an on-call night, juggling four tools to answer one simple question: what is wrong with these messages?",
    'story.s1t': 'The alert',
    'story.s1d': 'Pager rings: checkout events stalled. Half the flow runs on Apache Kafka, the other half on RabbitMQ.',
    'story.s2t': 'The tab maze',
    'story.s2d': 'A heavy Java client for Kafka, a browser tab for RabbitMQ Management, another for Schema Registry, and three terminal windows for CLI scripts.',
    'story.s3t': 'The scary button',
    'story.s3d': 'You just want to peek at 20 messages in a RabbitMQ DLQ without losing them or breaking order — one wrong click and they are gone.',
    'story.s4t': 'The replay script',
    'story.s4d': 'You end up writing a throwaway Node script at 3:30 a.m. to strip x-death headers and throttle replay so you do not DDoS your own consumer.',
    'story.s5time': 'THE NEXT MORNING',
    'story.s5t': 'The forge is lit',
    'story.s5d': 'Just like Hooksmith replaced WireMock boilerplate and LoadSmith replaced cloud load runners, MessageSmith was forged to unify Kafka and RabbitMQ in one safe, local-first desktop app.',
    'story.painTitle': '❌ The old way (split tools & scripts)',
    'story.pain1': '<strong>Two worlds, zero unity:</strong> One heavy client for Kafka, another web UI for RabbitMQ, and different shortcuts in each.',
    'story.pain2': '<strong>Destructive inspection:</strong> Fetching messages in RabbitMQ without care can ack and discard production payloads.',
    'story.pain3': '<strong>Blind DLQ recovery:</strong> No grouping by x-death reason, no dry run, and no rate control on replay.',
    'story.pain4': '<strong>Credentials scattered everywhere:</strong> Plaintext JSON files, env vars and cloud dashboards outside your machine.',
    'story.forgeTitle': '🔥 The MessageSmith way',
    'story.forge1': '<strong>Unified sidebar:</strong> All Kafka and RabbitMQ profiles side by side, tagged by environment and broker type.',
    'story.forge2': '<strong>Safe Peek & Live Spy:</strong> Inspect RabbitMQ queues with ack_requeue_true and stream Kafka topics without friction.',
    'story.forge3': '<strong>Throttled DLQ Replay:</strong> Group dead-letters by exception/reason, run a Dry Run first and strip x-death safely.',
    'story.forge4': '<strong>100% Local & Encrypted:</strong> Credentials encrypted via OS Electron safeStorage, zero telemetry, zero cloud.',
    'story.quote': '“If a developer has to open four tools at 2 a.m. just to see why an event failed, the tooling is broken — not the developer.”',
    'story.quoteBy': '',
    'feat.eyebrow': '🚀 MAIN FEATURES',
    'feat.title': 'Everything you used to open four tools for',
    'feat.subtitle': 'All profiles in a single sidebar, identified by type. Resizable edge-to-edge panels and tables.',
    'feat.k1': 'Cluster Overview & Brokers (log dirs, live dynamic settings)',
    'feat.k2': 'Virtualized message table with resizable columns, JSON highlighting & data masking',
    'feat.k3': 'Producer with real null keys, headers, batches up to 500k & dynamic tokens',
    'feat.k4': 'Consumer groups, lag & offset reset',
    'feat.k5': 'ACLs, Schema Registry, Kafka Connect & ksqlDB',
    'feat.r1': 'Create, purge & delete queues (classic, quorum, stream)',
    'feat.r2': 'Safe Peek (requeue) & Live Spy without losing messages',
    'feat.r3': 'Publish messages to any exchange or queue',
    'feat.r4': 'DLQ grouping by x-death with throttled replay & dry run',
    'feat.r5': 'SVG topology graph, health report & drain forecast',
    'feat.dTitle': 'Desktop & Automation <span class="tag desktop">DESKTOP</span>',
    'feat.d1': 'Dark Forge & Light Forge themes + adjustable font size',
    'feat.d2': 'UI in English, Portuguese & Spanish',
    'feat.d3': 'Credentials encrypted by the OS (Electron safeStorage)',
    'feat.d4': 'DNS/TCP/TLS network diagnostics & portable mode',
    'feat.d5': 'Loopback-only automation API & CLI',
    'fam.eyebrow': '⚡ THE *SMITH FAMILY',
    'fam.title': 'Same forge, same philosophy: local-first tools from dev to dev',
    'fam.subtitle': "If the tool doesn't exist the way a developer needs it, we forge it. Meet the siblings of MessageSmith.",
    'fam.hookRole': 'HTTP • WEBHOOKS • MOCKS',
    'fam.hookDesc': 'Local API & Webhook Forge — intercept HTTP/HTTPS traffic, mock responses with zero-config SSL, trigger async callbacks and replay requests offline.',
    'fam.loadRole': 'LOAD • STRESS • BENCHMARK',
    'fam.loadDesc': 'Local Load & Stress Testing Forge — benchmark HTTP APIs with real-time latency percentiles and throughput charts without cloud lock-in.',
    'fam.msgRole': 'KAFKA • RABBITMQ • DLQ',
    'fam.msgDesc': 'Local Kafka & RabbitMQ Forge — inspect topics and queues, run Safe Peek, replay dead-letters safely and manage schemas in one desktop app.',
    'fam.here': '📍 You are here',
    'fam.download': '⬇ Download v0.1.0',
    'qs.eyebrow': '🛠 QUICK START',
    'qs.title': 'Up and running in under a minute',
    'qs.subtitle': 'Node.js 22+ is all you need. No Docker, no account, no cloud.',
    'qs.downloadBtn': '⬇ Download Native Installer (Win / Linux / macOS)',
    'footer.privacy': 'Zero telemetry. Your data never leaves your machine.',
    'footer.siblings': 'Sibling apps:',
  },
  'pt-BR': {
    'nav.story': 'A Origem',
    'nav.screens': 'Prints do App',
    'nav.features': 'Recursos',
    'nav.family': '⚡ Família *Smith',
    'nav.quickstart': 'Início Rápido',
    'nav.download': '⬇ Baixar',
    'hero.badge': '100% OPEN SOURCE • LOCAL-FIRST • DE DEV PARA DEV',
    'hero.title': 'Uma única bancada nativa para <span class="accent">Kafka &amp; RabbitMQ</span>. Chega de abrir quatro ferramentas às 2h da manhã.',
    'hero.subtitle':
      'Inspecione tópicos e filas, faça Safe Peek sem perder mensagens, reprocessse DLQs com Dry Run e visualize sua topologia — em um único app desktop que roda na sua máquina e protege suas credenciais localmente.',
    'hero.ctaDownload': '⬇ Baixar v0.1.0',
    'hero.ctaStart': 'Começar Localmente',
    'hero.ctaStory': '☕ Conhecer a história',
    'car.eyebrow': '📸 INTERFACE REAL DA APLICAÇÃO',
    'car.t1': 'Tópicos & Mensagens',
    'car.t2': 'Cluster Overview',
    'car.t3': 'Brokers Overview',
    'car.t4': 'Consumers & Lag',
    'car.t5': 'Schema Registry',
    'car.t6': 'Safe Peek & Envio',
    'car.t7': 'Replay de DLQ',
    'car.t8': 'Grafo de Topologia',
    'car.t9': 'Health & Drain Forecast',
    'car.t10': 'Tema Claro',
    'car.d1': '<strong>1. Tópicos & Mensagens (Kafka):</strong> Tabela virtualizada com colunas redimensionáveis, JSON colorido, Data Masking e produtor em lote com tokens dinâmicos.',
    'car.d2': '<strong>2. Cluster Overview:</strong> Resumo imediato de brokers, controller ativo, tópicos, partições, URP, features habilitadas e configuração do cluster.',
    'car.d3': '<strong>3. Brokers Overview:</strong> Status dos nós, réplicas in-sync/out-of-sync, diretórios de log e configurações dinâmicas em tempo real.',
    'car.d4': '<strong>4. Consumers & Offsets:</strong> Inspecione consumer groups, lag por partição e faça reset de offsets por earliest, latest, timestamp ou offset.',
    'car.d5': '<strong>5. Schema Registry:</strong> Navegue por subjects Avro, JSON Schema e Protobuf, visualize versões e altere a compatibilidade.',
    'car.d6': '<strong>6. Safe Peek & Envio (RabbitMQ):</strong> Inspecione filas sem perder ou reordenar mensagens (ack_requeue_true) e publique mensagens direto na bancada.',
    'car.d7': '<strong>7. Busca & DLQ Replay:</strong> Agrupe dead-letters por motivo (x-death), simule com Dry Run e reenvie com controle de taxa.',
    'car.d8': '<strong>8. Topologia & Bindings:</strong> Grafo SVG interativo conectando exchanges, routing keys, filas e dead-letter exchanges.',
    'car.d9': '<strong>9. Health & Drain Forecast:</strong> Alertas automáticos de backlog crescendo ou fila parada e previsão de escoamento em tempo real.',
    'car.d10': '<strong>10. Tema Light Forge:</strong> Tema claro de alto contraste e ajuste de fonte, mantendo os painéis ocupando 100% da tela.',
    'story.eyebrow': '☕ DE DEV PARA DEV',
    'story.title': 'Nascido às 2h da manhã, diante de uma DLQ com 300.000 mensagens presas',
    'story.desc':
      'O MessageSmith não nasceu em uma reunião de planejamento. Nasceu em uma madrugada de plantão, alternando entre quatro ferramentas para responder uma pergunta simples: o que tem dentro dessas mensagens?',
    'story.s1t': 'O alerta',
    'story.s1d': 'O alarme toca: eventos de checkout travaram. Metade da arquitetura usa Apache Kafka, a outra metade usa RabbitMQ.',
    'story.s2t': 'O labirinto de abas',
    'story.s2d': 'Um cliente Java pesado para o Kafka, uma aba do navegador para o RabbitMQ Management, outra para o Schema Registry e três terminais com scripts soltos.',
    'story.s3t': 'O botão perigoso',
    'story.s3d': 'Você só quer espiar 20 mensagens de uma DLQ no RabbitMQ sem perdê-las nem bagunçar a ordem — um clique errado e os dados somem.',
    'story.s4t': 'O script improvisado',
    'story.s4d': 'Você acaba escrevendo um script descartável às 3h30 para remover headers x-death e limitar a taxa de replay para não derrubar seu próprio consumidor.',
    'story.s5time': 'NA MANHÃ SEGUINTE',
    'story.s5t': 'A forja é acesa',
    'story.s5d': 'Assim como o Hooksmith substituiu o boilerplate do WireMock e o LoadSmith substituiu runners na nuvem, o MessageSmith foi forjado para unir Kafka e RabbitMQ em um app seguro e local-first.',
    'story.painTitle': '❌ O sofrimento antigo (ferramentas picadas)',
    'story.pain1': '<strong>Dois mundos separados:</strong> Um cliente pesado para Kafka, outra UI web para RabbitMQ e atalhos diferentes em cada um.',
    'story.pain2': '<strong>Inspeção destrutiva:</strong> Buscar mensagens no RabbitMQ sem cuidado pode dar ack e descartar payloads de produção.',
    'story.pain3': '<strong>Replay no escuro:</strong> Sem agrupamento por x-death, sem Dry Run e sem controle de vazão.',
    'story.pain4': '<strong>Credenciais espalhadas:</strong> Arquivos JSON em texto puro, variáveis de ambiente e dashboards fora da sua máquina.',
    'story.forgeTitle': '🔥 O jeito MessageSmith',
    'story.forge1': '<strong>Sidebar unificada:</strong> Todos os perfis Kafka e RabbitMQ lado a lado, identificados por ambiente e tipo.',
    'story.forge2': '<strong>Safe Peek & Live Spy:</strong> Espie filas RabbitMQ com ack_requeue_true e acompanhe tópicos Kafka em tempo real.',
    'story.forge3': '<strong>DLQ Replay controlado:</strong> Agrupe por exceção/motivo, rode um Dry Run antes e limpe headers x-death com segurança.',
    'story.forge4': '<strong>100% Local & Criptografado:</strong> Credenciais cifradas via Electron safeStorage do SO, zero telemetria, zero nuvem.',
    'story.quote': '“Se um dev precisa abrir quatro ferramentas às 2h da manhã só para descobrir por que um evento falhou, o problema não é o código — é a ferramenta.”',
    'story.quoteBy': '',
    'feat.eyebrow': '🚀 RECURSOS PRINCIPAIS',
    'feat.title': 'Tudo o que antes exigia quatro ferramentas abertas',
    'feat.subtitle': 'Todos os perfis em uma única barra lateral. Painéis e tabelas redimensionáveis de ponta a ponta.',
    'feat.k1': 'Cluster Overview & Brokers (log dirs, settings dinâmicos)',
    'feat.k2': 'Tabela virtualizada com colunas ajustáveis, JSON colorido e Data Masking',
    'feat.k3': 'Produtor com key null real, headers, lote de até 500k e tokens dinâmicos',
    'feat.k4': 'Consumer groups, lag e reset de offsets',
    'feat.k5': 'ACLs, Schema Registry, Kafka Connect & ksqlDB',
    'feat.r1': 'Criar, limpar (purge) e remover filas (classic, quorum, stream)',
    'feat.r2': 'Safe Peek (requeue) e Live Spy sem perder mensagens',
    'feat.r3': 'Enviar mensagens direto para qualquer exchange ou fila',
    'feat.r4': 'Agrupamento de DLQ por x-death com Replay controlado e Dry Run',
    'feat.r5': 'Grafo de topologia SVG, Health Report e Drain Forecast',
    'feat.dTitle': 'Desktop & Automação <span class="tag desktop">DESKTOP</span>',
    'feat.d1': 'Temas Dark Forge e Light Forge + ajuste de tamanho de fonte',
    'feat.d2': 'Interface em Português (PT-BR), Inglês e Espanhol',
    'feat.d3': 'Credenciais criptografadas pelo SO (Electron safeStorage)',
    'feat.d4': 'Diagnóstico de rede DNS/TCP/TLS e modo portátil',
    'feat.d5': 'API local de automação (loopback) e CLI integrada',
    'fam.eyebrow': '⚡ A FAMÍLIA *SMITH',
    'fam.title': 'Mesma forja, mesma filosofia: ferramentas local-first de dev para dev',
    'fam.subtitle': 'Se a ferramenta não existe do jeito que o desenvolvedor precisa, nós forjamos. Conheça os irmãos do MessageSmith.',
    'fam.hookRole': 'HTTP • WEBHOOKS • MOCKS',
    'fam.hookDesc': 'Forja Local de APIs e Webhooks — intercepte tráfego HTTP/HTTPS, crie mocks com SSL automático, dispare callbacks assíncronos e faça replay offline.',
    'fam.loadRole': 'CARGA • ESTRESSE • BENCHMARK',
    'fam.loadDesc': 'Forja Local de Testes de Carga — avalie APIs HTTP com percentis de latência e gráficos de vazão em tempo real sem depender da nuvem.',
    'fam.msgRole': 'KAFKA • RABBITMQ • DLQ',
    'fam.msgDesc': 'Forja Local de Kafka e RabbitMQ — inspecione tópicos e filas, faça Safe Peek, reprocessse DLQs com segurança e gerencie schemas em um único app.',
    'fam.here': '📍 Você está aqui',
    'fam.download': '⬇ Baixar v0.1.0',
    'qs.eyebrow': '🛠 INÍCIO RÁPIDO',
    'qs.title': 'Rodando na sua máquina em menos de 1 minuto',
    'qs.subtitle': 'Você só precisa de Node.js 22+. Sem Docker, sem cadastro, sem nuvem.',
    'qs.downloadBtn': '⬇ Baixar Instalador Nativo (Win / Linux / macOS)',
    'footer.privacy': 'Zero telemetria. Seus dados nunca saem da sua máquina.',
    'footer.siblings': 'Apps irmãos:',
  },
  'es-ES': {
    'nav.story': 'El Origen',
    'nav.screens': 'Capturas',
    'nav.features': 'Funciones',
    'nav.family': '⚡ Familia *Smith',
    'nav.quickstart': 'Inicio Rápido',
    'nav.download': '⬇ Descargar',
    'hero.badge': '100% OPEN SOURCE • LOCAL-FIRST • DE DEV A DEV',
    'hero.title': 'Una única mesa de trabajo nativa para <span class="accent">Kafka y RabbitMQ</span>. Basta de cuatro herramientas a las 2 a.m.',
    'hero.subtitle':
      'Inspecciona tópicos y colas, haz Safe Peek sin perder mensajes, reenvía DLQs con Dry Run y visualiza tu topología — en una sola app de escritorio local que protege tus credenciales.',
    'hero.ctaDownload': '⬇ Descargar v0.1.0',
    'hero.ctaStart': 'Empezar Localmente',
    'hero.ctaStory': '☕ Conocer la historia',
    'car.eyebrow': '📸 INTERFAZ REAL DE LA APLICACIÓN',
    'car.t1': 'Tópicos y Mensajes',
    'car.t2': 'Cluster Overview',
    'car.t3': 'Brokers Overview',
    'car.t4': 'Consumers y Lag',
    'car.t5': 'Schema Registry',
    'car.t6': 'Safe Peek y Envío',
    'car.t7': 'Replay de DLQ',
    'car.t8': 'Grafo de Topología',
    'car.t9': 'Health & Drain Forecast',
    'car.t10': 'Tema Claro',
    'car.d1': '<strong>1. Tópicos y Mensajes (Kafka):</strong> Tabla virtualizada con columnas redimensionables, JSON coloreado, Data Masking y productor por lotes.',
    'car.d2': '<strong>2. Cluster Overview:</strong> Resumen instantáneo de brokers, controller activo, tópicos, particiones, URP y configuración del clúster.',
    'car.d3': '<strong>3. Brokers Overview:</strong> Estado de nodos, réplicas in-sync/out-of-sync, directorios de log y ajustes dinámicos en tiempo real.',
    'car.d4': '<strong>4. Consumers y Offsets:</strong> Inspecciona consumer groups, lag por partición y resetea offsets por earliest, latest, timestamp u offset.',
    'car.d5': '<strong>5. Schema Registry:</strong> Explora subjects Avro, JSON Schema y Protobuf, inspecciona versiones y cambia compatibilidad.',
    'car.d6': '<strong>6. Safe Peek y Envío (RabbitMQ):</strong> Inspecciona colas sin perder mensajes (ack_requeue_true) y publica directamente desde la app.',
    'car.d7': '<strong>7. Búsqueda y DLQ Replay:</strong> Agrupa dead-letters por x-death, simula con Dry Run y reenvía con límite de tasa.',
    'car.d8': '<strong>8. Topología y Bindings:</strong> Grafo SVG interactivo con exchanges, routing keys, colas y enlaces DLX.',
    'car.d9': '<strong>9. Health & Drain Forecast:</strong> Alertas de colas estancadas o backlog creciente y estimación de vaciado en tiempo real.',
    'car.d10': '<strong>10. Tema Light Forge:</strong> Tema claro de alto contraste y tamaño de fuente ajustable, ocupando toda la pantalla.',
    'story.eyebrow': '☕ DE DEV A DEV',
    'story.title': 'Nacido a las 2 a.m., frente a una DLQ con 300.000 mensajes atascados',
    'story.desc':
      'MessageSmith no nació en una reunión de planificación. Nació en una madrugada de guardia, saltando entre cuatro herramientas para responder una simple pregunta: ¿qué hay en estos mensajes?',
    'story.s1t': 'La alerta',
    'story.s1d': 'Suena la guardia: los eventos de checkout se detuvieron. La mitad corre en Apache Kafka y la otra mitad en RabbitMQ.',
    'story.s2t': 'El laberinto de pestañas',
    'story.s2d': 'Un cliente Java pesado para Kafka, una pestaña para RabbitMQ Management, otra para Schema Registry y tres terminales con scripts.',
    'story.s3t': 'El botón peligroso',
    'story.s3d': 'Solo quieres ver 20 mensajes de una DLQ en RabbitMQ sin perderlos ni alterar el orden — un clic equivocado y desaparecen.',
    'story.s4t': 'El script improvisado',
    'story.s4d': 'Terminas escribiendo un script desechable a las 3:30 a.m. para limpiar headers x-death y limitar la tasa de reenvío.',
    'story.s5time': 'A LA MAÑANA SIGUIENTE',
    'story.s5t': 'Se enciende la forja',
    'story.s5d': 'Igual que Hooksmith reemplazó el boilerplate de WireMock y LoadSmith reemplazó runners en la nube, MessageSmith une Kafka y RabbitMQ en una app segura y local-first.',
    'story.painTitle': '❌ El método antiguo (herramientas sueltas)',
    'story.pain1': '<strong>Dos mundos separados:</strong> Un cliente pesado para Kafka, otra UI web para RabbitMQ y atajos distintos.',
    'story.pain2': '<strong>Inspección destructiva:</strong> Leer mensajes en RabbitMQ sin cuidado puede hacer ack y descartar payloads reales.',
    'story.pain3': '<strong>Replay a ciegas:</strong> Sin agrupación por x-death, sin Dry Run y sin control de velocidad.',
    'story.pain4': '<strong>Credenciales dispersas:</strong> Archivos JSON en texto plano, variables de entorno y paneles fuera de tu equipo.',
    'story.forgeTitle': '🔥 El estilo MessageSmith',
    'story.forge1': '<strong>Barra lateral unificada:</strong> Todos tus perfiles Kafka y RabbitMQ juntos, etiquetados por entorno y tipo.',
    'story.forge2': '<strong>Safe Peek y Live Spy:</strong> Inspecciona colas RabbitMQ con ack_requeue_true y observa tópicos Kafka en vivo.',
    'story.forge3': '<strong>DLQ Replay controlado:</strong> Agrupa por motivo, ejecuta un Dry Run antes y limpia x-death de forma segura.',
    'story.forge4': '<strong>100% Local y Cifrado:</strong> Credenciales cifradas con Electron safeStorage del SO, cero telemetría, cero nube.',
    'story.quote': '“Si un desarrollador tiene que abrir cuatro herramientas a las 2 a.m. solo para ver por qué falló un evento, el problema es la herramienta.”',
    'story.quoteBy': '',
    'feat.eyebrow': '🚀 FUNCIONES PRINCIPALES',
    'feat.title': 'Todo lo que antes requería cuatro herramientas abiertas',
    'feat.subtitle': 'Todos los perfiles en una sola barra lateral. Paneles y tablas redimensionables de borde a borde.',
    'feat.k1': 'Cluster Overview y Brokers (log dirs, ajustes dinámicos)',
    'feat.k2': 'Tabla virtualizada con columnas ajustables, JSON coloreado y Data Masking',
    'feat.k3': 'Productor con key null real, headers, lotes de hasta 500k y tokens dinámicos',
    'feat.k4': 'Consumer groups, lag y reset de offsets',
    'feat.k5': 'ACLs, Schema Registry, Kafka Connect y ksqlDB',
    'feat.r1': 'Crear, vaciar (purge) y eliminar colas (classic, quorum, stream)',
    'feat.r2': 'Safe Peek (requeue) y Live Spy sin perder mensajes',
    'feat.r3': 'Publicar mensajes directo en cualquier exchange o cola',
    'feat.r4': 'Agrupación de DLQ por x-death con Replay controlado y Dry Run',
    'feat.r5': 'Grafo de topología SVG, Health Report y Drain Forecast',
    'feat.dTitle': 'Escritorio y Automatización <span class="tag desktop">DESKTOP</span>',
    'feat.d1': 'Temas Dark Forge y Light Forge + tamaño de fuente ajustable',
    'feat.d2': 'Interfaz en Inglés, Portugués y Español',
    'feat.d3': 'Credenciales cifradas por el SO (Electron safeStorage)',
    'feat.d4': 'Diagnóstico de red DNS/TCP/TLS y modo portátil',
    'feat.d5': 'API local de automatización (loopback) y CLI integrada',
    'fam.eyebrow': '⚡ LA FAMILIA *SMITH',
    'fam.title': 'Misma forja, misma filosofía: herramientas local-first de dev a dev',
    'fam.subtitle': 'Si la herramienta no existe como la necesita un desarrollador, la forjamos. Conoce a los hermanos de MessageSmith.',
    'fam.hookRole': 'HTTP • WEBHOOKS • MOCKS',
    'fam.hookDesc': 'Forja Local de APIs y Webhooks — intercepta tráfico HTTP/HTTPS, crea mocks con SSL automático, dispara callbacks asíncronos y haz replay offline.',
    'fam.loadRole': 'CARGA • ESTRÉS • BENCHMARK',
    'fam.loadDesc': 'Forja Local de Pruebas de Carga — mide APIs HTTP con percentiles de latencia y gráficos en tiempo real sin depender de la nube.',
    'fam.msgRole': 'KAFKA • RABBITMQ • DLQ',
    'fam.msgDesc': 'Forja Local de Kafka y RabbitMQ — inspecciona tópicos y colas, haz Safe Peek, reenvía DLQs de forma segura y gestiona schemas en una sola app.',
    'fam.here': '📍 Estás aquí',
    'fam.download': '⬇ Descargar v0.1.0',
    'qs.eyebrow': '🛠 INICIO RÁPIDO',
    'qs.title': 'Funcionando en tu equipo en menos de 1 minuto',
    'qs.subtitle': 'Solo necesitas Node.js 22+. Sin Docker, sin cuentas, sin nube.',
    'qs.downloadBtn': '⬇ Descargar Instalador Nativo (Win / Linux / macOS)',
    'footer.privacy': 'Cero telemetría. Tus datos nunca salen de tu equipo.',
    'footer.siblings': 'Apps hermanas:',
  },
};

const SLIDE_WINDOW_TITLES = [
  'MessageSmith — Topics & Messages (Apache Kafka)',
  'MessageSmith — Cluster Overview (Apache Kafka)',
  'MessageSmith — Brokers Overview (Apache Kafka)',
  'MessageSmith — Consumers & Offsets (Apache Kafka)',
  'MessageSmith — Schema Registry (Apache Kafka)',
  'MessageSmith — Queues & Safe Peek (RabbitMQ)',
  'MessageSmith — Search & DLQ Replay (RabbitMQ)',
  'MessageSmith — Topology & Bindings (RabbitMQ)',
  'MessageSmith — Health & Drain Forecast (RabbitMQ)',
  'MessageSmith — Light Forge Theme',
];

let currentLang = 'en';
let currentSlide = 0;
let carouselTimer = null;

function applyTheme(theme) {
  document.documentElement.setAttribute('data-theme', theme);
  const src = theme === 'dark' ? 'assets/logo-transparente.png' : 'assets/logo-white.png';
  const brandLogo = document.getElementById('brand-logo');
  if (brandLogo) brandLogo.setAttribute('src', src);
  document.querySelectorAll('.family-self-logo').forEach((img) => img.setAttribute('src', src));
  const themeBtn = document.getElementById('theme-toggle');
  if (themeBtn) themeBtn.textContent = theme === 'dark' ? '☀' : '☾';
  localStorage.setItem('ms-page-theme', theme);
}

function updateSlideCaption() {
  const dict = I18N[currentLang] || I18N.en;
  const captionEl = document.getElementById('carousel-caption');
  const titleEl = document.getElementById('carousel-window-title');
  if (captionEl) captionEl.innerHTML = dict[`car.d${currentSlide + 1}`] || '';
  if (titleEl) titleEl.textContent = SLIDE_WINDOW_TITLES[currentSlide] || 'MessageSmith';
}

function goToSlide(index) {
  const slides = document.querySelectorAll('.carousel-slide');
  const tabs = document.querySelectorAll('.carousel-tab');
  const dots = document.querySelectorAll('.carousel-dot');
  if (!slides.length) return;
  currentSlide = ((index % slides.length) + slides.length) % slides.length;
  slides.forEach((s, i) => s.classList.toggle('active', i === currentSlide));
  tabs.forEach((t, i) => t.classList.toggle('active', i === currentSlide));
  dots.forEach((d, i) => d.classList.toggle('active', i === currentSlide));
  updateSlideCaption();
}

function applyLang(lang) {
  currentLang = I18N[lang] ? lang : 'en';
  const dict = I18N[currentLang];
  document.documentElement.setAttribute('lang', currentLang);
  document.querySelectorAll('[data-i18n]').forEach((el) => {
    const key = el.getAttribute('data-i18n');
    if (key && dict[key]) el.innerHTML = dict[key];
  });
  updateSlideCaption();
  localStorage.setItem('ms-page-lang', currentLang);
}

// Dots do carrossel
const dotsContainer = document.getElementById('carousel-dots');
const slideCount = document.querySelectorAll('.carousel-slide').length;
if (dotsContainer && slideCount) {
  for (let i = 0; i < slideCount; i++) {
    const dot = document.createElement('button');
    dot.type = 'button';
    dot.className = `carousel-dot${i === 0 ? ' active' : ''}`;
    dot.setAttribute('aria-label', `Slide ${i + 1}`);
    dot.addEventListener('click', () => goToSlide(i));
    dotsContainer.appendChild(dot);
  }
}

document.querySelectorAll('.carousel-tab').forEach((tab) => {
  tab.addEventListener('click', () => goToSlide(Number(tab.getAttribute('data-slide-tab')) || 0));
});
document.getElementById('carousel-prev')?.addEventListener('click', () => goToSlide(currentSlide - 1));
document.getElementById('carousel-next')?.addEventListener('click', () => goToSlide(currentSlide + 1));

function startCarouselTimer() {
  stopCarouselTimer();
  carouselTimer = setInterval(() => goToSlide(currentSlide + 1), 6500);
}
function stopCarouselTimer() {
  if (carouselTimer) {
    clearInterval(carouselTimer);
    carouselTimer = null;
  }
}

const stage = document.getElementById('carousel-stage');
stage?.addEventListener('mouseenter', stopCarouselTimer);
stage?.addEventListener('mouseleave', startCarouselTimer);

// Lightbox para ampliar prints
const lightbox = document.getElementById('lightbox');
const lightboxImg = document.getElementById('lightbox-img');
document.querySelectorAll('.carousel-slide img').forEach((img) => {
  img.addEventListener('click', () => {
    if (!lightbox || !lightboxImg) return;
    lightboxImg.setAttribute('src', img.getAttribute('src') || '');
    lightbox.classList.add('open');
  });
});
lightbox?.addEventListener('click', () => lightbox.classList.remove('open'));
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') lightbox?.classList.remove('open');
});

// Inicialização de tema e idioma
const savedTheme = localStorage.getItem('ms-page-theme') || 'dark';
const savedLang = localStorage.getItem('ms-page-lang') || 'en';
applyTheme(savedTheme);
applyLang(savedLang);
goToSlide(0);
startCarouselTimer();

const langSelect = document.getElementById('lang-select');
if (langSelect) {
  langSelect.value = currentLang;
  langSelect.addEventListener('change', (e) => applyLang(e.target.value));
}

document.getElementById('theme-toggle')?.addEventListener('click', () => {
  const current = document.documentElement.getAttribute('data-theme') || 'dark';
  applyTheme(current === 'dark' ? 'light' : 'dark');
});
