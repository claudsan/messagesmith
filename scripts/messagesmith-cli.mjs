#!/usr/bin/env node
/**
 * MessageSmith CLI — Cliente leve para a API local de automação (127.0.0.1:47821).
 */
const BASE = process.env.MESSAGESMITH_API ?? 'http://127.0.0.1:47821';
const [, , cmd, arg1] = process.argv;

async function main() {
  if (!cmd || cmd === '--help' || cmd === '-h') {
    console.log(`MessageSmith CLI
Uso:
  node scripts/messagesmith-cli.mjs health
  node scripts/messagesmith-cli.mjs brokers
  node scripts/messagesmith-cli.mjs kafka-topics <brokerId>
  node scripts/messagesmith-cli.mjs rabbit-queues <brokerId>
  node scripts/messagesmith-cli.mjs rabbit-health <brokerId>
  node scripts/messagesmith-cli.mjs rabbit-forecast <brokerId>`);
    return;
  }

  let endpoint = '/health';
  if (cmd === 'brokers') endpoint = '/brokers';
  else if (cmd === 'kafka-topics' && arg1) endpoint = `/kafka/${encodeURIComponent(arg1)}/topics`;
  else if (cmd === 'rabbit-queues' && arg1) endpoint = `/rabbitmq/${encodeURIComponent(arg1)}/queues`;
  else if (cmd === 'rabbit-health' && arg1) endpoint = `/rabbitmq/${encodeURIComponent(arg1)}/health`;
  else if (cmd === 'rabbit-forecast' && arg1) endpoint = `/rabbitmq/${encodeURIComponent(arg1)}/forecast`;

  const res = await fetch(`${BASE}${endpoint}`);
  const data = await res.json();
  console.log(JSON.stringify(data, null, 2));
}

main().catch((err) => {
  console.error('Erro ao conectar à API local do MessageSmith:', err.message);
  process.exit(1);
});
