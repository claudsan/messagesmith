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

  private async fetchJson<T>(brokerId: string, apiPath: string): Promise<T> {
    const cfg = this.getRegistryConfig(brokerId);
    const base = cfg.url.replace(/\/+$/, '');
    const headers: Record<string, string> = { Accept: 'application/vnd.schemaregistry.v1+json, application/json' };

    if (cfg.username) {
      const password = this.store.resolveSecret(cfg.passwordRef) ?? '';
      headers.Authorization = `Basic ${Buffer.from(`${cfg.username}:${password}`, 'utf8').toString('base64')}`;
    }

    const res = await fetch(`${base}${apiPath}`, {
      headers,
      signal: AbortSignal.timeout(10_000),
    });

    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new Error(`Schema Registry HTTP ${res.status}: ${text || res.statusText}`);
    }

    return (await res.json()) as T;
  }
}
