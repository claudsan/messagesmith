import { describe, expect, it } from 'vitest';
import { parseConfluentWireFormat } from '../electron/services/kafkaService';

describe('parseConfluentWireFormat', () => {
  it('returns null payload for null input', () => {
    expect(parseConfluentWireFormat(null)).toEqual({ payload: null });
  });

  it('extracts magic byte 0x00 + big-endian schemaId and strips 5-byte header', () => {
    const header = Buffer.from([0x00, 0x00, 0x00, 0x04, 0x12]); // schemaId = 1042
    const body = Buffer.from('{"order_id":"ord_1"}', 'utf8');
    const frame = Buffer.concat([header, body]);

    const parsed = parseConfluentWireFormat(frame);
    expect(parsed.schemaId).toBe(1042);
    expect(parsed.payload?.toString('utf8')).toBe('{"order_id":"ord_1"}');
  });

  it('leaves non-wire-format JSON buffers untouched', () => {
    const raw = Buffer.from('{"plain":true}', 'utf8');
    const parsed = parseConfluentWireFormat(raw);
    expect(parsed.schemaId).toBeUndefined();
    expect(parsed.payload?.toString('utf8')).toBe('{"plain":true}');
  });
});
