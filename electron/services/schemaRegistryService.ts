import type {
  KafkaConnectionConfig,
  SchemaSubjectSummary,
  SchemaVersionDetail,
} from '../../shared/types';
import type { ConnectionStore } from './connectionStore';

export class SchemaRegistryService {
  constructor(private readonly store: ConnectionStore) {}

  public async listSubjects(brokerId: string): Promise<SchemaSubjectSummary[]> {
    const cfg = this.getRegistryConfig(brokerId);
    const subjects = await this.fetchJson<string[]>(brokerId, '/subjects');

    const summaries: SchemaSubjectSummary[] = [];
    for (const subject of subjects.slice(0, 100)) {
      try {
        const latest = await this.fetchJson<{
          version: number;
          schemaType?: string;
        }>(brokerId, `/subjects/${encodeURIComponent(subject)}/versions/latest`);

        let compatibility: SchemaSubjectSummary['compatibility'] = 'BACKWARD';
        try {
          const compat = await this.fetchJson<{ compatibilityLevel?: string }>(
            brokerId,
            `/config/${encodeURIComponent(subject)}`,
          );
          if (compat.compatibilityLevel) {
            compatibility = compat.compatibilityLevel as SchemaSubjectSummary['compatibility'];
          }
        } catch {
          // Usa default global se não houver override por subject
        }

        summaries.push({
          subject,
          latestVersion: latest.version,
          schemaType: (latest.schemaType as SchemaSubjectSummary['schemaType']) ?? 'AVRO',
          compatibility,
          provider: cfg.provider,
        });
      } catch {
        // Ignora subject sem versão acessível
      }
    }

    return summaries.sort((a, b) => a.subject.localeCompare(b.subject));
  }

  public async getSchemaVersion(
    brokerId: string,
    subject: string,
    version: number | 'latest',
  ): Promise<SchemaVersionDetail> {
    const cfg = this.getRegistryConfig(brokerId);
    const data = await this.fetchJson<{
      subject: string;
      version: number;
      id: number;
      schemaType?: string;
      schema: string;
    }>(brokerId, `/subjects/${encodeURIComponent(subject)}/versions/${version}`);

    return {
      subject: data.subject ?? subject,
      version: data.version,
      id: data.id,
      schemaType: (data.schemaType as SchemaVersionDetail['schemaType']) ?? 'AVRO',
      schema: data.schema,
      ...(cfg.provider ? {} : {}),
    };
  }

  public async registerSchema(
    brokerId: string,
    params: { subject: string; schemaType: 'AVRO' | 'JSON' | 'PROTOBUF'; schema: string },
  ): Promise<{ id: number }> {
    return this.fetchJson<{ id: number }>(
      brokerId,
      `/subjects/${encodeURIComponent(params.subject)}/versions`,
      {
        method: 'POST',
        body: JSON.stringify({
          schemaType: params.schemaType,
          schema: params.schema,
        }),
      },
    );
  }

  public async deleteSubject(brokerId: string, subject: string, permanent: boolean): Promise<void> {
    const basePath = `/subjects/${encodeURIComponent(subject)}`;
    await this.fetchJson<unknown>(brokerId, `${basePath}?permanent=false`, { method: 'DELETE' });
    if (permanent) {
      await this.fetchJson<unknown>(brokerId, `${basePath}?permanent=true`, { method: 'DELETE' });
    }
  }

  public async setCompatibility(
    brokerId: string,
    subject: string,
    compatibility: SchemaSubjectSummary['compatibility'],
  ): Promise<void> {
    await this.fetchJson<unknown>(
      brokerId,
      `/config/${encodeURIComponent(subject)}`,
      {
        method: 'PUT',
        body: JSON.stringify({ compatibility }),
      },
    );
  }

  private getRegistryConfig(brokerId: string) {
    const profile = this.store.getBroker(brokerId);
    if (!profile || profile.config.kind !== 'kafka') {
      throw new Error(`Perfil Kafka não encontrado: ${brokerId}`);
    }
    const cfg = profile.config as KafkaConnectionConfig;
    if (!cfg.schemaRegistry?.url) {
      throw new Error('Schema Registry não configurado neste perfil Kafka.');
    }
    return cfg.schemaRegistry;
  }

  private async fetchJson<T>(brokerId: string, apiPath: string, init?: RequestInit): Promise<T> {
    const cfg = this.getRegistryConfig(brokerId);
    const base = cfg.url.replace(/\/+$/, '');
    const headers: Record<string, string> = {
      Accept: 'application/vnd.schemaregistry.v1+json, application/json',
      'Content-Type': 'application/vnd.schemaregistry.v1+json',
    };

    if (cfg.username) {
      const password = this.store.resolveSecret(cfg.passwordRef) ?? '';
      headers.Authorization = `Basic ${Buffer.from(`${cfg.username}:${password}`, 'utf8').toString('base64')}`;
    }

    const res = await fetch(`${base}${apiPath}`, {
      ...init,
      headers: { ...headers, ...(init?.headers ?? {}) },
      signal: AbortSignal.timeout(10_000),
    });

    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new Error(`Schema Registry HTTP ${res.status}: ${text || res.statusText}`);
    }

    return (await res.json()) as T;
  }
}
