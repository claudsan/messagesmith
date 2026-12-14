import { describe, expect, it } from 'vitest';
import en from '../src/i18n/locales/en.json';
import ptBr from '../src/i18n/locales/pt-BR.json';
import esEs from '../src/i18n/locales/es-ES.json';

function flattenKeys(obj: Record<string, unknown>, prefix = ''): string[] {
  const keys: string[] = [];
  for (const [k, v] of Object.entries(obj)) {
    const full = prefix ? `${prefix}.${k}` : k;
    if (v && typeof v === 'object' && !Array.isArray(v)) {
      keys.push(...flattenKeys(v as Record<string, unknown>, full));
    } else {
      keys.push(full);
    }
  }
  return keys.sort();
}

describe('i18n locale parity', () => {
  it('keeps identical translation keys across en, pt-BR and es-ES', () => {
    const enKeys = flattenKeys(en);
    const ptKeys = flattenKeys(ptBr);
    const esKeys = flattenKeys(esEs);

    expect(ptKeys).toEqual(enKeys);
    expect(esKeys).toEqual(enKeys);
  });
});
