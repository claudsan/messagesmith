import http from 'node:http';
import type { ConnectionStore } from './connectionStore';
import type { KafkaService } from './kafkaService';
import type { RabbitService } from './rabbitService';
import type { KafkaProduceRequest } from '../../shared/types';

function sendJson(res: http.ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(body));
}

async function readJsonBody<T>(req: http.IncomingMessage): Promise<T> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return JSON.parse(Buffer.concat(chunks).toString('utf8')) as T;
}

/**
 * Servidor HTTP local em 127.0.0.1 para automação CLI e agentes locais sem expor na rede externa.
 */
export class LocalAutomationServer {
  private server: http.Server | null = null;

  constructor(
    private readonly store: ConnectionStore,
    private readonly kafka: KafkaService,
    private readonly rabbit: RabbitService,
    private readonly port = 47821,
  ) {}

  public start(): void {
    if (this.server) return;
    this.server = http.createServer((req, res) => {
      void this.handleRequest(req, res);
    });
    this.server.on('error', (err) => {
      this.store.appendLog('warn', 'ipc', `API local não iniciada na porta ${this.port}: ${err.message}`);
    });
    this.server.listen(this.port, '127.0.0.1', () => {
      this.store.appendLog('info', 'ipc', `API local de automação ativa em http://127.0.0.1:${this.port}`);
    });
  }

  public stop(): void {
    this.server?.close();
    this.server = null;
  }

  private async handleRequest(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', `http://127.0.0.1:${this.port}`);
    const parts = url.pathname.split('/').filter(Boolean);

    try {
      if (req.method === 'GET' && url.pathname === '/health') {
        return sendJson(res, 200, { ok: true, service: 'messagesmith', port: this.port });
      }

      if (req.method === 'GET' && url.pathname === '/brokers') {
        const brokers = this.store.listBrokers().map((b) => ({
          id: b.id,
          name: b.name,
          kind: b.kind,
          environment: b.environment,
        }));
        return sendJson(res, 200, { ok: true, data: brokers });
      }

      if (parts[0] === 'kafka' && parts[1]) {
        const brokerId = decodeURIComponent(parts[1]);
        if (req.method === 'GET' && parts[2] === 'topics') {
          const data = await this.kafka.listTopics(brokerId);
          return sendJson(res, 200, { ok: true, data });
        }
        if (req.method === 'POST' && parts[2] === 'produce') {
          const body = await readJsonBody<KafkaProduceRequest>(req);
          const data = await this.kafka.produceMessages(brokerId, body);
          return sendJson(res, 200, { ok: true, data });
        }
      }

      if (parts[0] === 'rabbitmq' && parts[1]) {
        const brokerId = decodeURIComponent(parts[1]);
        const vhost = url.searchParams.get('vhost') ?? undefined;
        if (req.method === 'GET' && parts[2] === 'queues') {
          const data = await this.rabbit.listQueues(brokerId, vhost);
          return sendJson(res, 200, { ok: true, data });
        }
        if (req.method === 'GET' && parts[2] === 'health') {
          const data = await this.rabbit.getHealthReport(brokerId, vhost);
          return sendJson(res, 200, { ok: true, data });
        }
        if (req.method === 'GET' && parts[2] === 'forecast') {
          const data = await this.rabbit.getDrainForecast(brokerId, vhost);
          return sendJson(res, 200, { ok: true, data });
        }
      }

      sendJson(res, 404, { ok: false, error: 'Endpoint não encontrado' });
    } catch (err) {
      sendJson(res, 500, { ok: false, error: err instanceof Error ? err.message : String(err) });
    }
  }
}
