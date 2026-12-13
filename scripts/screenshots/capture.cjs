/**
 * MessageSmith — Gerador de screenshots para a landing page (GitHub Pages).
 *
 * Uso:
 *   npm run build
 *   npx electron scripts/screenshots/capture.cjs
 *
 * Carrega o renderer de produção (dist/index.html) com um preload mock
 * (dados de demonstração) e navega pela UI capturando as telas principais
 * em docs/assets/screenshots/.
 */
const { app, BrowserWindow } = require('electron');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.resolve(__dirname, '..', '..');
const OUT_DIR = path.join(ROOT, 'docs', 'assets', 'screenshots');
const WIDTH = 1600;
const HEIGHT = 960;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Clica no primeiro elemento clicável cujo texto contenha `text`. */
function clickTextScript(text, { exact = false, selector = 'button, [role="button"], a, li, div, span, tr' } = {}) {
  return `(() => {
    const wanted = ${JSON.stringify(text)}.toLowerCase();
    const els = Array.from(document.querySelectorAll(${JSON.stringify(selector)}));
    const match = (el) => {
      const t = (el.innerText || '').trim().toLowerCase();
      return ${exact} ? t === wanted : t.includes(wanted);
    };
    // Prefere o elemento mais interno que casa com o texto
    const candidates = els.filter(match).filter((el) => !Array.from(el.children).some(match));
    const el = candidates[0];
    if (!el) return false;
    (el.closest('button, [role="button"], tr') || el).click();
    return true;
  })()`;
}

async function run() {
  fs.mkdirSync(OUT_DIR, { recursive: true });

  const win = new BrowserWindow({
    width: WIDTH,
    height: HEIGHT,
    useContentSize: true,
    frame: false,
    show: false,
    backgroundColor: '#050507',
    webPreferences: {
      preload: path.join(__dirname, 'mock-preload.cjs'),
      contextIsolation: false,
      nodeIntegration: false,
      sandbox: false,
    },
  });

  const exec = (js) => win.webContents.executeJavaScript(js, true);
  const click = async (text, opts) => {
    const okClick = await exec(clickTextScript(text, opts));
    if (!okClick) console.warn(`[capture] elemento não encontrado: "${text}"`);
    await sleep(700);
    return okClick;
  };
  /** Seleciona o perfil pelo nome e clica no botão Connect do próprio card. */
  const connectProfile = async (name) => {
    const okClick = await exec(`(() => {
      const label = Array.from(document.querySelectorAll('aside *, nav *, div'))
        .find((el) => el.children.length === 0 && (el.innerText || '').trim() === ${JSON.stringify(name)});
      if (!label) return false;
      let card = label.parentElement;
      while (card && !Array.from(card.querySelectorAll('button')).some((b) => /^(connect|disconnect)$/i.test(b.innerText.trim()))) card = card.parentElement;
      if (!card) return false;
      card.click();
      const btn = Array.from(card.querySelectorAll('button')).find((b) => /^connect$/i.test(b.innerText.trim()));
      if (btn) btn.click();
      return true;
    })()`);
    if (!okClick) console.warn(`[capture] perfil não encontrado: "${name}"`);
    await sleep(1500);
  };
  const fetchLatest = async () => {
    if (!(await exec(clickTextScript('Fetch Latest', { selector: 'button' })))) await click('Buscar', { selector: 'button' });
    await sleep(900);
  };
  const shot = async (name) => {
    await sleep(600);
    const img = await win.webContents.capturePage();
    fs.writeFileSync(path.join(OUT_DIR, `${name}.png`), img.toPNG());
    console.log(`[capture] ${name}.png`);
  };
  const boot = async (theme) => {
    await exec(`localStorage.setItem('messagesmith-theme', '${theme}'); localStorage.setItem('messagesmith-lang', 'en'); localStorage.setItem('messagesmith-font-size', '14');`);
    win.webContents.reload();
    await new Promise((r) => win.webContents.once('did-finish-load', r));
    await sleep(1500);
  };

  await win.loadFile(path.join(ROOT, 'dist', 'index.html'));
  await boot('dark');

  // ------------------------------------------------------------------ Kafka
  await connectProfile('Local Kafka (Docker)');

  await click('Topics & Messages');
  await click('orders.created', { exact: true });
  await fetchLatest();
  await exec(`(() => { const r = document.querySelector('[role="row"][data-index], tbody tr, [data-row-index]'); if (r) r.click(); })()`);
  await sleep(500);
  await shot('01-kafka-topics-messages');

  await click('Cluster Overview');
  await shot('02-kafka-cluster-overview');

  await click('Brokers', { exact: true, selector: 'button' });
  await click('kafka-1.local');
  await shot('03-kafka-brokers');

  await click('Consumers & Offsets');
  await click('checkout-order-processor');
  await shot('04-kafka-consumers');

  await click('Schema Registry');
  await sleep(1200);
  await click('orders.created-value');
  await sleep(800);
  await shot('05-kafka-schema-registry');

  // --------------------------------------------------------------- RabbitMQ
  await connectProfile('Local RabbitMQ');

  await click('Queues & Streams');
  await click('orders.process', { exact: true });
  await click('Safe Peek', { exact: true });
  await sleep(600);
  await exec(`(() => { const r = document.querySelector('[role="row"][data-index], tbody tr, [data-row-index]'); if (r) r.click(); })()`);
  await shot('06-rabbit-safe-peek');

  await click('Search & DLQ Replay');
  if (!(await exec(clickTextScript('Group Dead-Letters', { selector: 'button' })))) await click('Agrupar', { selector: 'button' });
  await sleep(800);
  await shot('07-rabbit-dlq-replay');

  await click('Topology & Bindings');
  await shot('08-rabbit-topology');

  await click('Health & Drain Forecast');
  await shot('09-rabbit-health');

  // ------------------------------------------------------------ Tema claro
  await boot('light');
  await connectProfile('Local Kafka (Docker)');
  await click('Topics & Messages');
  await click('orders.created', { exact: true });
  await fetchLatest();
  await exec(`(() => { const r = document.querySelector('[role="row"][data-index], tbody tr, [data-row-index]'); if (r) r.click(); })()`);
  await shot('10-kafka-light-theme');

  await exec(`localStorage.setItem('messagesmith-theme', 'dark');`);
  app.quit();
}

app.whenReady().then(run).catch((err) => {
  console.error(err);
  app.exit(1);
});
