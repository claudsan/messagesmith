import type { KafkaConnectionConfig } from '../../shared/types';
import type { ConnectionStore } from './connectionStore';

export class KsqlDbService {
  constructor(private readonly store: ConnectionStore) {}

  public async execute(
    brokerId: string,
    statement: string,
  ): Promise<{ columns: string[]; rows: unknown[] }> {
    const cfg = this.getKsqlConfig(brokerId);
    const base = cfg.url.replace(/\/+$/, '');
    const trimmed = statement.trim();
    const isSelect = /^select\b/i.test(trimmed);

    const headers: Record<string, string> = {
      Accept: 'application/vnd.ksql.v1+json, application/json',
      'Content-Type': 'application/vnd.ksql.v1+json',
    };
    if (cfg.username) {
      const password = this.store.resolveSecret(cfg.passwordRef) ?? '';
      headers.Authorization = `Basic ${Buffer.from(`${cfg.username}:${password}`, 'utf8').toString('base64')}`;
    }

    const endpoint = isSelect ? '/query' : '/ksql';
    const res = await fetch(`${base}${endpoint}`, {
      method: 'POST',
      headers,
      body: JSON.stringify({
        ksql: trimmed.endsWith(';') ? trimmed : `${trimmed};`,
        streamsProperties: { 'ksql.streams.auto.offset.reset': 'earliest' },
      }),
      signal: AbortSignal.timeout(12_000),
    });

    if (!res.ok) {
      const errText = await res.text().catch(() => '');
      throw new Error(`ksqlDB HTTP ${res.status}: ${errText || res.statusText}`);
    }

    const rawText = await res.text();
    const parsed = this.parseKsqlResponse(rawText, isSelect);
    return parsed;
  }

  private parseKsqlResponse(rawText: string, isSelect: boolean): { columns: string[]; rows: unknown[] } {
    if (!isSelect) {
      const json = JSON.parse(rawText) as Array<Record<string, unknown>>;
      const first = json[0] ?? {};
      const listKey = ['streams', 'tables', 'queries', 'topics', 'connectors'].find((k) =>
        Array.isArray(first[k]),
      );
      if (listKey && Array.isArray(first[listKey])) {
        const items = first[listKey] as Array<Record<string, unknown>>;
        const columns = items.length > 0 ? Object.keys(items[0]) : ['result'];
        return { columns, rows: items };
      }
      return {
        columns: Object.keys(first).length > 0 ? Object.keys(first) : ['response'],
        rows: json,
      };
    }

    // /query retorna linhas JSON ou array JSON dependendo da versão
    const lines = rawText
      .split('\n')
      .map((l) => l.trim().replace(/^\[|,$/g, ''))
      .filter((l) => l.startsWith('{'));

    let columns: string[] = [];
    const rows: unknown[] = [];

    for (const line of lines.slice(0, 200)) {
      try {
        const obj = JSON.parse(line) as Record<string, unknown>;
        if (obj.header && typeof obj.header === 'object') {
          const schemaStr = String((obj.header as Record<string, unknown>).schema ?? '');
          columns = schemaStr
            .split(',')
            .map((s) => s.trim().split(/\s+/)[0].replace(/`/g, ''))
            .filter(Boolean);
        } else if (obj.row && typeof obj.row === 'object') {
          const vals = (obj.row as Record<string, unknown>).columns;
          if (Array.isArray(vals)) {
            const record: Record<string, unknown> = {};
            columns.forEach((col, i) => {
              record[col || `col_${i}`] = vals[i];
            });
            rows.push(record);
          }
        }
      } catch {
        // Ignora linha parcial
      }
    }

    return { columns: columns.length > 0 ? columns : ['row'], rows };
  }

  private getKsqlConfig(brokerId: string) {
    const profile = this.store.getBroker(brokerId);
    if (!profile || profile.config.kind !== 'kafka') {
      throw new Error(`Perfil Kafka não encontrado: ${brokerId}`);
    }
    const cfg = profile.config as KafkaConnectionConfig;
    if (!cfg.ksqlDb?.url) {
      throw new Error('ksqlDB URL não configurada neste perfil Kafka.');
    }
    return cfg.ksqlDb;
  }
}
