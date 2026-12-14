import { describe, expect, it } from 'vitest';
import { detectFormatHint, renderDynamicTokens } from '../electron/services/kafkaService';

describe('renderDynamicTokens', () => {
  it('preserves real null values', () => {
    expect(renderDynamicTokens(null, 1)).toBeNull();
  });

  it('expands uuid, counter, now, timestamp and bounded int tokens', () => {
    const out = renderDynamicTokens(
      '{"id":"{{uuid}}","seq":{{counter}},"ts":"{{now}}","epoch":{{timestamp}},"n":{{int:10:20}}}',
      42,
    );
    expect(out).not.toBeNull();
    const parsed = JSON.parse(out!);
    expect(parsed.id).toMatch(/^[0-9a-f-]{36}$/i);
    expect(parsed.seq).toBe(42);
    expect(Date.parse(parsed.ts)).not.toBeNaN();
    expect(typeof parsed.epoch).toBe('number');
    expect(parsed.n).toBeGreaterThanOrEqual(10);
    expect(parsed.n).toBeLessThanOrEqual(20);
  });

  it('handles inverted int bounds safely', () => {
    expect(renderDynamicTokens('{{int:50:10}}', 1)).toBe('50');
  });
});

describe('detectFormatHint', () => {
  it('detects null, json, xml and text payloads', () => {
    expect(detectFormatHint(null)).toBe('null');
    expect(detectFormatHint('{"ok":true}')).toBe('json');
    expect(detectFormatHint('  [1, 2, 3]  ')).toBe('json');
    expect(detectFormatHint('<order id="1"/>')).toBe('xml');
    expect(detectFormatHint('plain text')).toBe('text');
  });
});
