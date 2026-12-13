const I18N = {
  en: {
    'nav.origin': 'Origin',
    'nav.capabilities': 'Capabilities',
    'nav.ecosystem': '⚡ Sibling Apps',
    'nav.quickstart': 'Quick Start',
    'nav.privacy': 'Privacy',
    'hero.badge': '100% OPEN SOURCE • LOCAL-FIRST • NO DOCKER',
    'hero.title': 'One Native Desktop Forge for Apache Kafka & RabbitMQ',
    'hero.subtitle':
      'Inspect topics and queues, stream live messages, replay dead-letters safely, manage schemas and ACLs — completely offline, encrypted locally, and built by devs for devs.',
    'hero.ctaStart': 'Get Started Locally',
    'hero.ctaRepo': 'Explore Source on GitHub',
    'origin.title': 'The Origin: Built by Devs, for Devs',
    'origin.subtitle':
      "Debugging distributed messaging shouldn't require two heavy apps, extra Docker containers, or fragile CLI scripts.",
    'origin.c1Title': 'The Split-Tool Tax',
    'origin.c1Desc':
      'One Java desktop client just for Kafka, another browser tab for RabbitMQ Management, and endless terminal one-liners.',
    'origin.c2Title': 'Safe, Local-First Debugging',
    'origin.c2Desc':
      'Safe Peek (ack_requeue_true) without losing RabbitMQ messages, JSON Data Masking, and OS-level safeStorage encryption.',
    'cap.title': 'Unified Capabilities',
    'cap.subtitle':
      'Switch between Kafka and RabbitMQ profiles from a single sidebar with edge-to-edge resizable workbench panels.',
    'cap.k1': 'Cluster Overview & Brokers (Log Dirs, live Settings)',
    'cap.k2': 'Virtualized message table with JSON/HEX & Data Masking',
    'cap.k3': 'Producer with null keys, batch up to 500k & dynamic tokens',
    'cap.k4': 'Consumers, ACLs, Schema Registry, Connect & ksqlDB',
    'cap.r1': 'Create, purge & delete queues (classic, quorum, stream)',
    'cap.r2': 'Safe Peek & Live Spy without losing or reordering messages',
    'cap.r3': 'DLQ grouping (x-death) & throttled Replay with Dry Run',
    'cap.r4': 'SVG Topology Graph, Health Report & Drain Forecast',
    'cap.uTitle': 'Desktop & Automation',
    'cap.u1': 'Dark Forge & Light Forge themes + adjustable font size',
    'cap.u2': 'Multilingual UI (EN-US, PT-BR, ES-ES)',
    'cap.u3': 'DNS/TCP/TLS network diagnostics & portable mode',
    'cap.u4': 'Loopback-only local automation API & CLI',
    'qs.title': 'Quick Start & Local CLI',
    'qs.subtitle': 'Run from source in seconds with Node.js 22+.',
    'eco.title': 'The *Smith Ecosystem — Sibling Apps',
    'eco.subtitle': 'Part of a 100% open-source, offline-first suite of native desktop developer tools.',
    'eco.hookDesc':
      'Local API & Webhook Forge — intercept HTTP/HTTPS traffic, mock responses with zero-config SSL, trigger async callbacks, and replay requests offline.',
    'eco.loadDesc':
      'Local Load & Stress Testing Forge — benchmark HTTP APIs and endpoints with real-time latency percentiles and throughput charts without cloud lock-in.',
    'priv.title': '100% Local & Open Source',
    'priv.subtitle':
      'Zero telemetry, zero cloud relays. All broker credentials are encrypted locally via Electron safeStorage.',
  },
  'pt-BR': {
    'nav.origin': 'Origem',
    'nav.capabilities': 'Recursos',
    'nav.ecosystem': '⚡ Apps Irmãos',
    'nav.quickstart': 'Início Rápido',
    'nav.privacy': 'Privacidade',
    'hero.badge': '100% OPEN SOURCE • LOCAL-FIRST • SEM DOCKER',
    'hero.title': 'Uma Forja Desktop Nativa para Apache Kafka & RabbitMQ',
    'hero.subtitle':
      'Inspecione tópicos e filas, acompanhe streams ao vivo, faça replay seguro de dead-letters, gerencie schemas e ACLs — 100% offline, cifrado localmente e feito por devs para devs.',
    'hero.ctaStart': 'Começar Localmente',
    'hero.ctaRepo': 'Ver Código no GitHub',
    'origin.title': 'A Origem: Feito por Devs, para Devs',
    'origin.subtitle':
      'Depurar mensageria distribuída não deveria exigir dois apps pesados, containers Docker extras ou scripts frágeis no terminal.',
    'origin.c1Title': 'O Imposto das Ferramentas Divididas',
    'origin.c1Desc':
      'Um cliente Java pesado só para Kafka, outra aba do navegador para o RabbitMQ Management e dezenas de comandos no terminal.',
    'origin.c2Title': 'Debugging Seguro & Local-First',
    'origin.c2Desc':
      'Safe Peek (ack_requeue_true) sem perder mensagens no RabbitMQ, Data Masking JSON e credenciais cifradas via safeStorage.',
    'cap.title': 'Recursos Unificados',
    'cap.subtitle':
      'Alterne entre perfis Kafka e RabbitMQ na mesma barra lateral com painéis redimensionáveis borda-a-borda.',
    'cap.k1': 'Cluster Overview & Brokers (Log Dirs e Settings ao vivo)',
    'cap.k2': 'Tabela virtualizada de mensagens com JSON/HEX e Data Masking',
    'cap.k3': 'Produtor com null real, lotes até 500k e tokens dinâmicos',
    'cap.k4': 'Consumers, ACLs, Schema Registry, Connect & ksqlDB',
    'cap.r1': 'Criar, esvaziar (Purge) e excluir filas (classic, quorum, stream)',
    'cap.r2': 'Safe Peek & Live Spy sem perder ou reordenar mensagens',
    'cap.r3': 'Agrupamento de DLQ (x-death) e Replay com throttling & Dry Run',
    'cap.r4': 'Grafo SVG de Topologia, Health Report & Drain Forecast',
    'cap.uTitle': 'Desktop & Automação',
    'cap.u1': 'Temas Dark Forge & Light Forge + fonte ajustável',
    'cap.u2': 'Interface multilíngue (EN-US, PT-BR, ES-ES)',
    'cap.u3': 'Diagnóstico DNS/TCP/TLS e modo portátil',
    'cap.u4': 'API local de automação (127.0.0.1) & CLI',
    'qs.title': 'Início Rápido & CLI Local',
    'qs.subtitle': 'Execute a partir do código-fonte em segundos com Node.js 22+.',
    'eco.title': 'Ecossistema *Smith — Apps Irmãos',
    'eco.subtitle': 'Parte de uma suíte 100% open-source e offline-first de ferramentas desktop nativas.',
    'eco.hookDesc':
      'Forja Local de APIs & Webhooks — intercepte tráfego HTTP/HTTPS, crie mocks com SSL zero-config, dispare callbacks assíncronos e faça replay offline.',
    'eco.loadDesc':
      'Forja Local de Testes de Carga — meça performance de APIs HTTP com percentis de latência e gráficos em tempo real sem depender de nuvem.',
    'priv.title': '100% Local & Open Source',
    'priv.subtitle':
      'Zero telemetria, zero serviços em nuvem. Todas as credenciais ficam cifradas localmente com Electron safeStorage.',
  },
  'es-ES': {
    'nav.origin': 'Origen',
    'nav.capabilities': 'Capacidades',
    'nav.ecosystem': '⚡ Apps Hermanas',
    'nav.quickstart': 'Inicio Rápido',
    'nav.privacy': 'Privacidad',
    'hero.badge': '100% OPEN SOURCE • LOCAL-FIRST • SIN DOCKER',
    'hero.title': 'Una Forja de Escritorio Nativa para Apache Kafka y RabbitMQ',
    'hero.subtitle':
      'Inspecciona tópicos y colas, sigue streams en vivo, reenvía dead-letters de forma segura y gestiona schemas y ACLs — 100% offline, cifrado localmente y hecho por devs para devs.',
    'hero.ctaStart': 'Empezar Localmente',
    'hero.ctaRepo': 'Ver Código en GitHub',
    'origin.title': 'El Origen: Hecho por Devs, para Devs',
    'origin.subtitle':
      'Depurar mensajería distribuida no debería exigir dos apps pesadas, contenedores Docker extra o scripts frágiles en la terminal.',
    'origin.c1Title': 'El Impuesto de Herramientas Separadas',
    'origin.c1Desc':
      'Un cliente Java pesado solo para Kafka, otra pestaña del navegador para RabbitMQ Management y decenas de comandos en la terminal.',
    'origin.c2Title': 'Debugging Seguro y Local-First',
    'origin.c2Desc':
      'Safe Peek (ack_requeue_true) sin perder mensajes en RabbitMQ, Data Masking JSON y credenciales cifradas con safeStorage.',
    'cap.title': 'Capacidades Unificadas',
    'cap.subtitle':
      'Cambia entre perfiles de Kafka y RabbitMQ desde una sola barra lateral con paneles redimensionables de borde a borde.',
    'cap.k1': 'Cluster Overview y Brokers (Log Dirs y Settings en vivo)',
    'cap.k2': 'Tabla virtualizada de mensajes con JSON/HEX y Data Masking',
    'cap.k3': 'Productor con null real, lotes de hasta 500k y tokens dinámicos',
    'cap.k4': 'Consumers, ACLs, Schema Registry, Connect y ksqlDB',
    'cap.r1': 'Crear, vaciar (Purge) y eliminar colas (classic, quorum, stream)',
    'cap.r2': 'Safe Peek y Live Spy sin perder ni reordenar mensajes',
    'cap.r3': 'Agrupación de DLQ (x-death) y Replay con throttling y Dry Run',
    'cap.r4': 'Grafo SVG de Topología, Health Report y Drain Forecast',
    'cap.uTitle': 'Escritorio y Automatización',
    'cap.u1': 'Temas Dark Forge y Light Forge + tamaño de fuente ajustable',
    'cap.u2': 'Interfaz multilingüe (EN-US, PT-BR, ES-ES)',
    'cap.u3': 'Diagnóstico DNS/TCP/TLS y modo portátil',
    'cap.u4': 'API local de automatización (127.0.0.1) y CLI',
    'qs.title': 'Inicio Rápido y CLI Local',
    'qs.subtitle': 'Ejecuta desde el código fuente en segundos con Node.js 22+.',
    'eco.title': 'Ecosistema *Smith — Apps Hermanas',
    'eco.subtitle': 'Parte de una suite 100% open-source y offline-first de herramientas de escritorio nativas.',
    'eco.hookDesc':
      'Forja Local de APIs y Webhooks — intercepta tráfico HTTP/HTTPS, crea mocks con SSL zero-config, dispara callbacks asíncronos y haz replay offline.',
    'eco.loadDesc':
      'Forja Local de Pruebas de Carga — mide el rendimiento de APIs HTTP con percentiles de latencia y gráficos en tiempo real sin depender de la nube.',
    'priv.title': '100% Local y Open Source',
    'priv.subtitle':
      'Cero telemetría, cero relés en la nube. Todas las credenciales se cifran localmente mediante Electron safeStorage.',
  },
};

function applyTheme(theme) {
  document.documentElement.setAttribute('data-theme', theme);
  const logo = document.getElementById('brand-logo');
  if (logo) {
    logo.setAttribute('src', theme === 'dark' ? 'assets/logo-transparente.png' : 'assets/logo-white.png');
  }
  localStorage.setItem('ms-page-theme', theme);
}

function applyLang(lang) {
  const dict = I18N[lang] || I18N.en;
  document.querySelectorAll('[data-i18n]').forEach((el) => {
    const key = el.getAttribute('data-i18n');
    if (key && dict[key]) el.textContent = dict[key];
  });
  localStorage.setItem('ms-page-lang', lang);
}

const savedTheme = localStorage.getItem('ms-page-theme') || 'dark';
const savedLang = localStorage.getItem('ms-page-lang') || 'en';
applyTheme(savedTheme);
applyLang(savedLang);

const langSelect = document.getElementById('lang-select');
if (langSelect) {
  langSelect.value = savedLang;
  langSelect.addEventListener('change', (e) => applyLang(e.target.value));
}

const themeBtn = document.getElementById('theme-toggle');
if (themeBtn) {
  themeBtn.addEventListener('click', () => {
    const current = document.documentElement.getAttribute('data-theme') || 'dark';
    applyTheme(current === 'dark' ? 'light' : 'dark');
  });
}

document.querySelectorAll('.preview-tab').forEach((btn) => {
  btn.addEventListener('click', () => {
    const target = btn.getAttribute('data-preview');
    document.querySelectorAll('.preview-tab').forEach((b) => b.classList.remove('active'));
    btn.classList.add('active');
    const kafkaEl = document.getElementById('preview-kafka');
    const rabbitEl = document.getElementById('preview-rabbit');
    if (kafkaEl && rabbitEl) {
      kafkaEl.style.display = target === 'kafka' ? 'flex' : 'none';
      rabbitEl.style.display = target === 'rabbit' ? 'flex' : 'none';
    }
  });
});
