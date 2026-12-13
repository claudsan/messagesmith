import { describe, it, expect } from 'vitest';
import { applyJsonDataMasking } from '../electron/services/dataMasking';
import type { DataMaskingRule } from '../shared/types';

describe('applyJsonDataMasking', () => {
  const rules: DataMaskingRule[] = [
    { id: 'r1', name: 'CPF', fieldPaths: ['$.cpf'], strategy: 'redact', enabled: true },
    { id: 'r2', name: 'Email', fieldPaths: ['$.user.email'], strategy: 'partial_mask', enabled: true },
    { id: 'r3', name: 'Token', fieldPaths: ['$.token'], strategy: 'hash_sha256', enabled: true },
  ];

  it('redacts, partially masks, and hashes configured JSON paths', () => {
    const payload = JSON.stringify({
      cpf: '12345678900',
      user: { email: 'alice@example.com' },
      token: 'secret-token-value',
      safe: 'keep-me',
    });

    const result = applyJsonDataMasking(payload, rules);
    expect(result.maskedFields).toEqual(['$.cpf', '$.user.email', '$.token']);

    const parsed = JSON.parse(result.value!);
    expect(parsed.cpf).toBe('***REDACTED***');
    expect(parsed.user.email).toMatch(/^al\*+om$/);
    expect(parsed.token).toMatch(/^sha256:[a-f0-9]{12}$/);
    expect(parsed.safe).toBe('keep-me');
  });

  it('returns non-JSON payloads untouched', () => {
    const result = applyJsonDataMasking('plain text message', rules);
    expect(result.value).toBe('plain text message');
    expect(result.maskedFields).toEqual([]);
  });

  it('preserves null payloads', () => {
    const result = applyJsonDataMasking(null, rules);
    expect(result.value).toBeNull();
    expect(result.maskedFields).toEqual([]);
  });
});
