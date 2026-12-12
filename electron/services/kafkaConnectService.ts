import type { KafkaConnectEndpoint, KafkaConnectionConfig, KafkaConnectorSummary } from '../../shared/types';
import type { ConnectionStore } from './connectionStore';

interface ConnectStatusResponse {
  name: string;
  type?: 'source' | 'sink';
  connector?: { state?: string; worker_id?: string };
  tasks?: Array<{ id: number; state?: string; worker_id?: string }>;
}

export class KafkaConnectService {
  constructor(private readonly store: ConnectionStore) {}

  public async listConnectors(brokerId: string): Promise<KafkaConnectorSummary[]> {
    const endpoints = this.getEndpoints(brokerId);
    const results: KafkaConnectorSummary[] = [];

    for (const ep of endpoints) {
      const names = await this.fetchJson<string[]>(ep, '/connectors');
      for (const name of names) {
        try {
          const [status, info] = await Promise.all([
            this.fetchJson<ConnectStatusResponse>(ep, `/connectors/${encodeURIComponent(name)}/status`),
            this.fetchJson<{ config?: Record<string, string>; type?: 'source' | 'sink' }>(
              ep,
              `/connectors/${encodeURIComponent(name)}`,
            ),
          ]);
          const tasks = status.tasks ?? [];
          results.push({
            clusterId: ep.name || ep.id,
            name,
            type: status.type ?? info.type ?? 'source',
            connectorClass: info.config?.['connector.class'] ?? 'unknown',
            state: (status.connector?.state as KafkaConnectorSummary['state']) ?? 'UNASSIGNED',
            tasksRunning: tasks.filter((t) => t.state === 'RUNNING').length,
            tasksFailed: tasks.filter((t) => t.state === 'FAILED').length,
            tasksTotal: tasks.length,
            workerId: status.connector?.worker_id,
          });
        } catch {
          // Ignora conector inacessível
        }
      }
    }

    return results.sort((a, b) => a.name.localeCompare(b.name));
  }

  private getEndpoints(brokerId: string): KafkaConnectEndpoint[] {
    const profile = this.store.getBroker(brokerId);
    if (!profile || profile.config.kind !== 'kafka') {
      throw new Error(`Perfil Kafka não encontrado: ${brokerId}`);
    }
    const cfg = profile.config as KafkaConnectionConfig;
    if (!cfg.connectEndpoints || cfg.connectEndpoints.length === 0) {
      throw new Error('Nenhum endpoint Kafka Connect configurado neste perfil.');
    }
    return cfg.connectEndpoints;
  }

  private async fetchJson<T>(ep: KafkaConnectEndpoint, apiPath: string): Promise<T> {
    const base = ep.url.replace(/\/+$/, '');
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (ep.username) {
      const password = this.store.resolveSecret(ep.passwordRef) ?? '';
      headers.Authorization = `Basic ${Buffer.from(`${ep.username}:${password}`, 'utf8').toString('base64')}`;
    }

    const res = await fetch(`${base}${apiPath}`, {
      headers,
      signal: AbortSignal.timeout(10_000),
    });

    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new Error(`Kafka Connect HTTP ${res.status}: ${text || res.statusText}`);
    }

    return (await res.json()) as T;
  }
}
