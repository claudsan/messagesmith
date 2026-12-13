import crypto from 'node:crypto';
import type { DataMaskingRule } from '../../shared/types';

function maskValue(raw: unknown, strategy: DataMaskingRule['strategy']): string {
  const str = typeof raw === 'string' ? raw : JSON.stringify(raw);
  if (strategy === 'hash_sha256') {
    return `sha256:${crypto.createHash('sha256').update(str).digest('hex').slice(0, 12)}`;
  }
  if (strategy === 'partial_mask') {
    if (str.length <= 4) return '****';
    return `${str.slice(0, 2)}${'*'.repeat(Math.min(8, str.length - 4))}${str.slice(-2)}`;
  }
  return '***REDACTED***';
}

function maskAtPath(
  node: Record<string, unknown>,
  segments: string[],
  strategy: DataMaskingRule['strategy'],
  fullPath: string,
  maskedPaths: string[],
): void {
  const [head, ...rest] = segments;
  if (!head || !(head in node)) return;

  if (rest.length === 0) {
    if (node[head] !== undefined && node[head] !== null) {
      node[head] = maskValue(node[head], strategy);
      maskedPaths.push(fullPath);
    }
    return;
  }

  const next = node[head];
  if (Array.isArray(next)) {
    for (const item of next) {
      if (typeof item === 'object' && item !== null) {
        maskAtPath(item as Record<string, unknown>, rest, strategy, fullPath, maskedPaths);
      }
    }
  } else if (typeof next === 'object' && next !== null) {
    maskAtPath(next as Record<string, unknown>, rest, strategy, fullPath, maskedPaths);
  }
}

/**
 * Aplica regras de Data Masking/Obfuscation em payloads JSON com caminhos tipo `$.cpf` ou `$.user.email`.
 */
export function applyJsonDataMasking(
  payload: string | null,
  rules: DataMaskingRule[],
): { value: string | null; maskedFields: string[] } {
  if (payload === null) return { value: null, maskedFields: [] };
  const activeRules = rules.filter((r) => r.enabled && r.fieldPaths.length > 0);
  if (activeRules.length === 0) return { value: payload, maskedFields: [] };

  let parsed: unknown;
  try {
    parsed = JSON.parse(payload);
  } catch {
    return { value: payload, maskedFields: [] };
  }

  if (typeof parsed !== 'object' || parsed === null) {
    return { value: payload, maskedFields: [] };
  }

  const maskedFields: string[] = [];
  const root = parsed as Record<string, unknown>;

  for (const rule of activeRules) {
    for (const rawPath of rule.fieldPaths) {
      const cleaned = rawPath.trim().replace(/^\$\.?/, '');
      if (!cleaned) continue;
      maskAtPath(root, cleaned.split('.'), rule.strategy, rawPath, maskedFields);
    }
  }

  if (maskedFields.length === 0) return { value: payload, maskedFields: [] };
  return { value: JSON.stringify(root), maskedFields };
}
