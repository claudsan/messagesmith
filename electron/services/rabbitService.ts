import amqp from 'amqplib';
import crypto from 'node:crypto';
import type {
  RabbitConnectionConfig,
  RabbitDeathHeader,
  RabbitDlqGroup,
  RabbitDrainForecast,
  RabbitHealthFinding,
  RabbitMessageRecord,
  RabbitNodeOverview,
  RabbitQueueSummary,
  RabbitReplayRequest,
  RabbitReplayResult,
  RabbitSafePeekRequest,
  RabbitTopologyGraph,
} from '../../shared/types';
import type { ConnectionStore } from './connectionStore';
import type { StreamManager } from './streamManager';

interface MgmtMessageRaw {
  payload: string;
  payload_encoding: 'string' | 'base64';
  payload_bytes: number;
  redelivered: boolean;
  exchange: string;
  routing_key: string;
  properties?: {
    content_type?: string;
    message_id?: string;
    correlation_id?: string;
    timestamp?: number;
    headers?: Record<string, unknown>;
  };
}

function parseDeathHeaders(headers: Record<string, unknown> | undefined): RabbitDeathHeader[] {
  const raw = headers?.['x-death'];
  if (!Array.isArray(raw)) return [];
  return raw
    .filter((item): item is Record<string, unknown> => typeof item === 'object' && item !== null)
    .map((item) => ({
      queue: String(item.queue ?? ''),
      reason: String(item.reason ?? 'unknown'),
      count: Number(item.count ?? 1),
      exchange: String(item.exchange ?? ''),
      routingKeys: Array.isArray(item['routing-keys'])
        ? item['routing-keys'].map((r) => String(r))
        : [],
      time: typeof item.time === 'number' ? item.time : undefined,
    }));
}

export class RabbitService {
  private cachedPeekMessages = new Map<string, RabbitMessageRecord[]>();
  private liveSpyTimers = new Map<string, NodeJS.Timeout>();

  constructor(
    private readonly store: ConnectionStore,
    private readonly streamManager: StreamManager,
  ) {}

  public startLiveSpy(
    streamId: string,
    brokerId: string,
    vhost: string,
    queue: string,
    filterText?: string,
  ): void {
    this.stopLiveSpy(streamId);
    this.streamManager.start({ streamId, brokerId, kind: 'rabbitmq', target: queue, filterText });

    const seen = new Set<string>();
    const poll = async () => {
      try {
        const msgs = await this.safePeek(brokerId, {
          vhost,
          queue,
          count: 50,
          requeueMode: 'ack_requeue_true',
          filter: filterText ? { text: filterText } : undefined,
        });
        for (const m of msgs) {
          const fingerprint = `${m.messageId ?? ''}:${m.routingKey}:${m.payload.slice(0, 64)}`;
          if (seen.has(fingerprint)) continue;
          seen.add(fingerprint);
          if (seen.size > 1000) {
            const first = seen.values().next().value;
            if (first !== undefined) seen.delete(first);
          }
          this.streamManager.pushRecord(streamId, m);
        }
      } catch {
        // Ignora erro transitório de polling no Live Spy
      }
    };

    void poll();
    const timer = setInterval(() => void poll(), 1500);
    this.liveSpyTimers.set(streamId, timer);
  }

  public stopLiveSpy(streamId: string): void {
    const timer = this.liveSpyTimers.get(streamId);
    if (timer) {
      clearInterval(timer);
      this.liveSpyTimers.delete(streamId);
    }
    this.streamManager.stop(streamId);
  }

  public async listNodes(brokerId: string): Promise<RabbitNodeOverview[]> {
    const raw = await this.mgmtFetch<Array<Record<string, unknown>>>(brokerId, '/api/nodes');
    return raw.map((n) => ({
      name: String(n.name ?? 'rabbit@localhost'),
      running: Boolean(n.running ?? true),
      erlangVersion: String(n.erlang_version ?? ''),
      rabbitVersion: String(n.rabbit_version ?? ''),
      memUsedBytes: Number(n.mem_used ?? 0),
      memLimitBytes: Number(n.mem_limit ?? 0),
      memAlarm: Boolean(n.mem_alarm ?? false),
      diskFreeBytes: Number(n.disk_free ?? 0),
      diskFreeLimitBytes: Number(n.disk_free_limit ?? 0),
      diskAlarm: Boolean(n.disk_free_alarm ?? false),
      fdUsed: Number(n.fd_used ?? 0),
      fdTotal: Number(n.fd_total ?? 0),
      uptimeMs: Number(n.uptime ?? 0),
    }));
  }

  public async listQueues(brokerId: string, vhost?: string): Promise<RabbitQueueSummary[]> {
    const targetVhost = vhost ?? this.getConfig(brokerId).vhost ?? '/';
    const encodedVhost = encodeURIComponent(targetVhost);
    const raw = await this.mgmtFetch<Array<Record<string, unknown>>>(brokerId, `/api/queues/${encodedVhost}`);

    return raw.map((q) => {
      const msgStats = (q.message_stats ?? {}) as Record<string, Record<string, unknown>>;
      const args = (q.arguments ?? {}) as Record<string, unknown>;
      return {
        name: String(q.name ?? ''),
        vhost: String(q.vhost ?? targetVhost),
        type: (String(q.type ?? 'classic') as RabbitQueueSummary['type']),
        state: (String(q.state ?? 'running') as RabbitQueueSummary['state']),
        durable: Boolean(q.durable ?? true),
        autoDelete: Boolean(q.auto_delete ?? false),
        consumers: Number(q.consumers ?? 0),
        messagesReady: Number(q.messages_ready ?? 0),
        messagesUnacked: Number(q.messages_unacknowledged ?? 0),
        messagesTotal: Number(q.messages ?? 0),
        publishRatePerSec: Number(msgStats.publish_details?.rate ?? 0),
        deliverAckRatePerSec: Number(msgStats.ack_details?.rate ?? msgStats.deliver_get_details?.rate ?? 0),
        dlxExchange: args['x-dead-letter-exchange'] ? String(args['x-dead-letter-exchange']) : undefined,
        dlxRoutingKey: args['x-dead-letter-routing-key'] ? String(args['x-dead-letter-routing-key']) : undefined,
        memoryBytes: Number(q.memory ?? 0),
      };
    });
  }

  public async createQueue(
    brokerId: string,
    params: { vhost: string; name: string; type: 'classic' | 'quorum' | 'stream'; durable: boolean; dlxExchange?: string },
  ): Promise<void> {
    const vhost = encodeURIComponent(params.vhost || '/');
    const name = encodeURIComponent(params.name);
    const args: Record<string, unknown> = { 'x-queue-type': params.type };
    if (params.dlxExchange?.trim()) {
      args['x-dead-letter-exchange'] = params.dlxExchange.trim();
    }
    await this.mgmtFetch<unknown>(brokerId, `/api/queues/${vhost}/${name}`, {
      method: 'PUT',
      body: JSON.stringify({
        durable: params.durable,
        auto_delete: false,
        arguments: args,
      }),
    });
  }

  public async deleteQueue(brokerId: string, vhost: string, queue: string): Promise<void> {
    const encVhost = encodeURIComponent(vhost || '/');
    const encQueue = encodeURIComponent(queue);
    await this.mgmtFetch<unknown>(brokerId, `/api/queues/${encVhost}/${encQueue}`, {
      method: 'DELETE',
    });
  }

  public async purgeQueue(brokerId: string, vhost: string, queue: string): Promise<void> {
    const encVhost = encodeURIComponent(vhost || '/');
    const encQueue = encodeURIComponent(queue);
    await this.mgmtFetch<unknown>(brokerId, `/api/queues/${encVhost}/${encQueue}/contents`, {
      method: 'DELETE',
    });
  }

  public async publishMessage(
    brokerId: string,
    params: {
      vhost: string;
      exchange: string;
      routingKey: string;
      payload: string;
      contentType?: string;
      headers?: Record<string, string>;
    },
  ): Promise<void> {
    const cfg = this.getConfig(brokerId);
    const password = this.store.resolveSecret(cfg.passwordRef) ?? 'guest';
    const url = new URL(cfg.amqpUrl);
    url.username = cfg.username;
    url.password = password;
    url.pathname = params.vhost === '/' ? '/' : `/${encodeURIComponent(params.vhost)}`;

    const conn = await amqp.connect(url.toString());
    const channel = await conn.createConfirmChannel();
    try {
      channel.publish(params.exchange, params.routingKey, Buffer.from(params.payload, 'utf8'), {
        contentType: params.contentType || 'application/json',
        headers: params.headers ?? {},
        persistent: true,
      });
      await channel.waitForConfirms();
    } finally {
      await channel.close().catch(() => undefined);
      await conn.close().catch(() => undefined);
    }
  }

  public async safePeek(brokerId: string, req: RabbitSafePeekRequest): Promise<RabbitMessageRecord[]> {
    const encodedVhost = encodeURIComponent(req.vhost || '/');
    const encodedQueue = encodeURIComponent(req.queue);
    const raw = await this.mgmtFetch<MgmtMessageRaw[]>(
      brokerId,
      `/api/queues/${encodedVhost}/${encodedQueue}/get`,
      {
        method: 'POST',
        body: JSON.stringify({
          count: Math.min(Math.max(req.count, 1), 500),
          ackmode: 'ack_requeue_true',
          encoding: 'auto',
          truncate: 50000,
        }),
      },
    );

    const mapped: RabbitMessageRecord[] = raw.map((m, idx) => {
      const headers = m.properties?.headers ?? {};
      return {
        id: m.properties?.message_id ?? `${req.queue}-${idx}-${crypto.randomUUID().slice(0, 8)}`,
        queue: req.queue,
        vhost: req.vhost,
        exchange: m.exchange,
        routingKey: m.routing_key,
        redelivered: m.redelivered,
        payload: m.payload,
        payloadEncoding: m.payload_encoding,
        sizeBytes: m.payload_bytes,
        contentType: m.properties?.content_type,
        messageId: m.properties?.message_id,
        correlationId: m.properties?.correlation_id,
        timestamp: m.properties?.timestamp ? m.properties.timestamp * 1000 : undefined,
        headers,
        deaths: parseDeathHeaders(headers),
      };
    });

    this.cachedPeekMessages.set(`${brokerId}:${req.vhost}:${req.queue}`, mapped);

    const filter = req.filter;
    if (!filter) return mapped;

    return mapped.filter((msg) => {
      if (filter.routingKey && !msg.routingKey.includes(filter.routingKey)) return false;
      if (filter.headerKey && !(filter.headerKey in msg.headers)) return false;
      if (filter.text) {
        const hay = `${msg.payload} ${msg.routingKey} ${JSON.stringify(msg.headers)}`.toLowerCase();
        if (!hay.includes(filter.text.toLowerCase())) return false;
      }
      if (filter.regex) {
        try {
          const re = new RegExp(filter.regex, 'i');
          if (!re.test(msg.payload)) return false;
        } catch {
          return false;
        }
      }
      return true;
    });
  }

  public async getDlqGroups(brokerId: string, vhost: string, queue: string): Promise<RabbitDlqGroup[]> {
    const messages = await this.safePeek(brokerId, {
      vhost,
      queue,
      count: 200,
      requeueMode: 'ack_requeue_true',
    });

    const groups = new Map<string, RabbitDlqGroup>();
    for (const m of messages) {
      const firstDeath = m.deaths?.[0];
      const reason = firstDeath?.reason ?? 'unknown';
      const originQueue = firstDeath?.queue ?? queue;
      const rk = firstDeath?.routingKeys?.[0] ?? m.routingKey;
      const groupKey = `${reason}::${originQueue}::${rk}`;

      const current = groups.get(groupKey) ?? {
        groupKey,
        reason,
        originQueue,
        routingKey: rk,
        totalDeaths: 0,
        messageCount: 0,
        sampleMessageIds: [],
      };

      current.messageCount += 1;
      current.totalDeaths += firstDeath?.count ?? 1;
      if (current.sampleMessageIds.length < 25) {
        current.sampleMessageIds.push(m.id);
      }
      groups.set(groupKey, current);
    }

    return Array.from(groups.values()).sort((a, b) => b.messageCount - a.messageCount);
  }

  public async replayMessages(brokerId: string, req: RabbitReplayRequest): Promise<RabbitReplayResult> {
    const started = performance.now();
    const cacheKey = `${brokerId}:${req.sourceVhost}:${req.sourceQueue}`;
    const cached = this.cachedPeekMessages.get(cacheKey) ?? [];
    const selected = cached.filter((m) => req.messageIds.includes(m.id));

    if (req.dryRun) {
      return {
        dryRun: true,
        attempted: selected.length,
        published: selected.length,
        failed: 0,
        durationMs: Math.round(performance.now() - started),
        errors: [],
      };
    }

    const cfg = this.getConfig(brokerId);
    const password = this.store.resolveSecret(cfg.passwordRef) ?? 'guest';
    const url = new URL(cfg.amqpUrl);
    url.username = cfg.username;
    url.password = password;
    url.pathname = req.sourceVhost === '/' ? '/' : `/${encodeURIComponent(req.sourceVhost)}`;

    const conn = await amqp.connect(url.toString());
    const channel = await conn.createConfirmChannel();
    const delayMs = req.throttleRatePerSec > 0 ? Math.floor(1000 / req.throttleRatePerSec) : 0;

    let published = 0;
    const errors: RabbitReplayResult['errors'] = [];

    try {
      for (const msg of selected) {
        try {
          const headers = { ...msg.headers };
          if (req.stripDeathHeaders) {
            delete headers['x-death'];
            delete headers['x-first-death-exchange'];
            delete headers['x-first-death-queue'];
            delete headers['x-first-death-reason'];
          }

          const buffer = msg.payloadEncoding === 'base64'
            ? Buffer.from(msg.payload, 'base64')
            : Buffer.from(msg.payload, 'utf8');

          channel.publish(req.targetExchange, req.targetRoutingKey || msg.routingKey, buffer, {
            contentType: msg.contentType,
            messageId: msg.messageId,
            correlationId: msg.correlationId,
            headers,
            persistent: true,
          });
          await channel.waitForConfirms();
          published += 1;

          if (delayMs > 0) {
            await new Promise((r) => setTimeout(r, delayMs));
          }
        } catch (err) {
          errors.push({
            messageId: msg.id,
            error: err instanceof Error ? err.message : String(err),
          });
        }
      }
    } finally {
      await channel.close().catch(() => undefined);
      await conn.close().catch(() => undefined);
    }

    return {
      dryRun: false,
      attempted: selected.length,
      published,
      failed: errors.length,
      durationMs: Math.round(performance.now() - started),
      errors,
    };
  }

  public async getTopology(brokerId: string, vhost: string): Promise<RabbitTopologyGraph> {
    const encodedVhost = encodeURIComponent(vhost || '/');
    const [exchangesRaw, queues, bindingsRaw] = await Promise.all([
      this.mgmtFetch<Array<Record<string, unknown>>>(brokerId, `/api/exchanges/${encodedVhost}`),
      this.listQueues(brokerId, vhost),
      this.mgmtFetch<Array<Record<string, unknown>>>(brokerId, `/api/bindings/${encodedVhost}`),
    ]);

    return {
      vhost,
      exchanges: exchangesRaw
        .filter((e) => Boolean(e.name))
        .map((e) => {
          const args = (e.arguments ?? {}) as Record<string, unknown>;
          return {
            name: String(e.name),
            type: (String(e.type ?? 'direct') as RabbitTopologyGraph['exchanges'][number]['type']),
            durable: Boolean(e.durable ?? true),
            internal: Boolean(e.internal ?? false),
            alternateExchange: args['alternate-exchange'] ? String(args['alternate-exchange']) : undefined,
          };
        }),
      queues: queues.map((q) => ({
        name: q.name,
        type: q.type,
        messagesTotal: q.messagesTotal,
        consumers: q.consumers,
        dlxExchange: q.dlxExchange,
      })),
      bindings: bindingsRaw
        .filter((b) => Boolean(b.source))
        .map((b) => ({
          source: String(b.source),
          destination: String(b.destination),
          destinationType: b.destination_type === 'exchange' ? 'exchange' : 'queue',
          routingKey: String(b.routing_key ?? ''),
          arguments: (b.arguments ?? {}) as Record<string, unknown>,
        })),
    };
  }

  public async createExchange(
    brokerId: string,
    params: { vhost: string; name: string; type: 'direct' | 'fanout' | 'topic' | 'headers'; durable: boolean },
  ): Promise<void> {
    const vhost = encodeURIComponent(params.vhost || '/');
    const name = encodeURIComponent(params.name);
    await this.mgmtFetch<unknown>(brokerId, `/api/exchanges/${vhost}/${name}`, {
      method: 'PUT',
      body: JSON.stringify({
        type: params.type,
        durable: params.durable,
        auto_delete: false,
      }),
    });
  }

  public async createBinding(
    brokerId: string,
    params: { vhost: string; source: string; destination: string; routingKey: string },
  ): Promise<void> {
    const vhost = encodeURIComponent(params.vhost || '/');
    const src = encodeURIComponent(params.source);
    const dst = encodeURIComponent(params.destination);
    await this.mgmtFetch<unknown>(brokerId, `/api/bindings/${vhost}/e/${src}/q/${dst}`, {
      method: 'POST',
      body: JSON.stringify({
        routing_key: params.routingKey,
        arguments: {},
      }),
    });
  }

  public async getHealthReport(brokerId: string, vhost?: string): Promise<RabbitHealthFinding[]> {
    const [nodes, queues] = await Promise.all([
      this.listNodes(brokerId).catch(() => []),
      this.listQueues(brokerId, vhost),
    ]);

    const findings: RabbitHealthFinding[] = [];

    for (const n of nodes) {
      if (n.memAlarm) {
        findings.push({
          id: `mem-${n.name}`,
          severity: 'critical',
          targetType: 'node',
          targetName: n.name,
          code: 'MEMORY_ALARM',
          title: 'Alarme de Memória Ativo',
          detail: 'O nó atingiu o watermark de memória e está bloqueando publishers.',
        });
      }
      if (n.diskAlarm) {
        findings.push({
          id: `disk-${n.name}`,
          severity: 'critical',
          targetType: 'node',
          targetName: n.name,
          code: 'DISK_ALARM',
          title: 'Alarme de Disco Ativo',
          detail: 'Espaço livre em disco abaixo do limite configurado.',
        });
      }
    }

    for (const q of queues) {
      const isDlq = /dlq|dead/i.test(q.name);
      if (isDlq && q.messagesTotal > 0) {
        findings.push({
          id: `dlq-${q.name}`,
          severity: q.messagesTotal > 100 ? 'critical' : 'warning',
          targetType: 'queue',
          targetName: q.name,
          code: 'DLQ_ACCUMULATION',
          title: 'Dead-Letters Acumuladas',
          detail: `${q.messagesTotal} mensagens aguardando inspeção/replay.`,
          metricValue: `${q.messagesTotal} msgs`,
        });
      } else if (q.consumers === 0 && q.messagesReady > 0) {
        findings.push({
          id: `nocons-${q.name}`,
          severity: 'warning',
          targetType: 'queue',
          targetName: q.name,
          code: 'NO_CONSUMERS',
          title: 'Fila com Backlog e Sem Consumers',
          detail: `${q.messagesReady} mensagens prontas sem nenhum consumidor conectado.`,
          metricValue: `${q.messagesReady} ready`,
        });
      }

      if (q.publishRatePerSec > q.deliverAckRatePerSec && q.messagesReady > 50) {
        findings.push({
          id: `backlog-${q.name}`,
          severity: 'warning',
          targetType: 'queue',
          targetName: q.name,
          code: 'BACKLOG_GROWING',
          title: 'Backlog Crescendo',
          detail: `Taxa de entrada (${q.publishRatePerSec.toFixed(1)}/s) maior que consumo (${q.deliverAckRatePerSec.toFixed(1)}/s).`,
        });
      }

      if (q.messagesUnacked > 500) {
        findings.push({
          id: `unacked-${q.name}`,
          severity: 'info',
          targetType: 'queue',
          targetName: q.name,
          code: 'HIGH_UNACKED',
          title: 'Alto Volume de Unacked',
          detail: `${q.messagesUnacked} mensagens entregues aguardando ACK (verificar prefetch).`,
        });
      }
    }

    return findings;
  }

  public async getDrainForecast(brokerId: string, vhost?: string): Promise<RabbitDrainForecast[]> {
    const queues = await this.listQueues(brokerId, vhost);
    return queues.map((q) => {
      if (q.messagesReady === 0) {
        return {
          queue: q.name,
          messagesReady: 0,
          publishRatePerSec: q.publishRatePerSec,
          consumeRatePerSec: q.deliverAckRatePerSec,
          netDrainRatePerSec: q.deliverAckRatePerSec - q.publishRatePerSec,
          estimatedSecondsToDrain: 0,
          status: 'empty',
        };
      }

      const net = q.deliverAckRatePerSec - q.publishRatePerSec;
      if (net > 0.01) {
        return {
          queue: q.name,
          messagesReady: q.messagesReady,
          publishRatePerSec: q.publishRatePerSec,
          consumeRatePerSec: q.deliverAckRatePerSec,
          netDrainRatePerSec: net,
          estimatedSecondsToDrain: Math.ceil(q.messagesReady / net),
          status: 'draining',
        };
      }

      return {
        queue: q.name,
        messagesReady: q.messagesReady,
        publishRatePerSec: q.publishRatePerSec,
        consumeRatePerSec: q.deliverAckRatePerSec,
        netDrainRatePerSec: net,
        estimatedSecondsToDrain: null,
        status: net < -0.01 ? 'growing' : 'stalled',
      };
    });
  }

  private getConfig(brokerId: string): RabbitConnectionConfig {
    const profile = this.store.getBroker(brokerId);
    if (!profile || profile.config.kind !== 'rabbitmq') {
      throw new Error(`Perfil RabbitMQ não encontrado: ${brokerId}`);
    }
    return profile.config;
  }

  private async mgmtFetch<T>(brokerId: string, apiPath: string, init?: RequestInit): Promise<T> {
    const cfg = this.getConfig(brokerId);
    const password = this.store.resolveSecret(cfg.passwordRef) ?? 'guest';
    const auth = Buffer.from(`${cfg.username}:${password}`, 'utf8').toString('base64');
    const base = cfg.managementUrl.replace(/\/+$/, '');

    const doFetch = async (targetBase: string): Promise<Response> =>
      fetch(`${targetBase}${apiPath}`, {
        ...init,
        headers: {
          Authorization: `Basic ${auth}`,
          'Content-Type': 'application/json',
          ...(init?.headers ?? {}),
        },
        signal: AbortSignal.timeout(cfg.requestTimeoutMs || 10_000),
      });

    let res: Response;
    try {
      res = await doFetch(base);
    } catch (err) {
      // Fallback para 127.0.0.1 quando localhost resolve para IPv6 (::1) e o RabbitMQ ouve apenas em IPv4
      if (base.includes('://localhost')) {
        try {
          res = await doFetch(base.replace('://localhost', '://127.0.0.1'));
        } catch (fallbackErr) {
          throw new Error(this.formatFetchError(base, fallbackErr));
        }
      } else {
        throw new Error(this.formatFetchError(base, err));
      }
    }

    if (!res.ok) {
      const body = await res.text().catch(() => '');
      throw new Error(`RabbitMQ Management HTTP ${res.status}: ${body || res.statusText}`);
    }

    if (res.status === 204) return undefined as T;
    const text = await res.text();
    if (!text) return undefined as T;
    return JSON.parse(text) as T;
  }

  private formatFetchError(baseUrl: string, err: unknown): string {
    if (err instanceof Error) {
      const cause = (err as Error & { cause?: unknown }).cause;
      const causeMsg =
        cause instanceof Error
          ? cause.message || (cause as NodeJS.ErrnoException).code
          : cause
            ? String(cause)
            : '';
      const detail = causeMsg || err.message;
      const hint =
        detail.includes('Expected HTTP/') && baseUrl.includes(':5672')
          ? ' — A porta 5672 é AMQP binário; use a porta da Management HTTP API (ex.: http://localhost:15672).'
          : '';
      return `Falha ao acessar RabbitMQ Management API (${baseUrl}): ${detail}${hint}`;
    }
    return `Falha ao acessar RabbitMQ Management API (${baseUrl}): ${String(err)}`;
  }
}
