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

  public async performAction(
    brokerId: string,
    params: {
      clusterId: string;
      name: string;
      action: 'pause' | 'resume' | 'restart' | 'restart_failed_tasks' | 'reset_offsets' | 'delete';
    },
  ): Promise<void> {
    const ep = this.resolveEndpoint(brokerId, params.clusterId);
    const encoded = encodeURIComponent(params.name);

    switch (params.action) {
      case 'pause':
        await this.fetchRaw(ep, `/connectors/${encoded}/pause`, { method: 'PUT' });
        break;
      case 'resume':
        await this.fetchRaw(ep, `/connectors/${encoded}/resume`, { method: 'PUT' });
        break;
      case 'restart':
        await this.fetchRaw(ep, `/connectors/${encoded}/restart`, { method: 'POST' });
        break;
      case 'restart_failed_tasks': {
        const status = await this.fetchJson<ConnectStatusResponse>(ep, `/connectors/${encoded}/status`);
        const failed = (status.tasks ?? []).filter((t) => t.state === 'FAILED');
        for (const t of failed) {
          await this.fetchRaw(ep, `/connectors/${encoded}/tasks/${t.id}/restart`, { method: 'POST' });
        }
        break;
      }
      case 'reset_offsets':
        await this.fetchRaw(ep, `/connectors/${encoded}/offsets`, { method: 'DELETE' });
        break;
      case 'delete':
        await this.fetchRaw(ep, `/connectors/${encoded}`, { method: 'DELETE' });
        break;
    }
  }

  public async upsertConnector(
    brokerId: string,
    params: { clusterId: string; name: string; config: Record<string, string> },
  ): Promise<void> {
    const ep = this.resolveEndpoint(brokerId, params.clusterId);
    await this.fetchRaw(ep, `/connectors/${encodeURIComponent(params.name)}/config`, {
      method: 'PUT',
      body: JSON.stringify(params.config),
    });
  }

  private resolveEndpoint(brokerId: string, clusterId: string): KafkaConnectEndpoint {
    const endpoints = this.getEndpoints(brokerId);
    return endpoints.find((e) => e.name === clusterId || e.id === clusterId) ?? endpoints[0];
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
    const res = await this.fetchRaw(ep, apiPath);
    return (await res.json()) as T;
  }

  private async fetchRaw(ep: KafkaConnectEndpoint, apiPath: string, init?: RequestInit): Promise<Response> {
    const base = ep.url.replace(/\/+$/, '');
    const headers: Record<string, string> = {
      Accept: 'application/json',
      'Content-Type': 'application/json',
    };
    if (ep.username) {
      const password = this.store.resolveSecret(ep.passwordRef) ?? '';
      headers.Authorization = `Basic ${Buffer.from(`${ep.username}:${password}`, 'utf8').toString('base64')}`;
    }

    const res = await fetch(`${base}${apiPath}`, {
      ...init,
      headers: { ...headers, ...(init?.headers ?? {}) },
      signal: AbortSignal.timeout(10_000),
    });

    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new Error(`Kafka Connect HTTP ${res.status}: ${text || res.statusText}`);
    }

    return res;
  }
}
