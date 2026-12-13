import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import type { BrowserWindow } from 'electron';
import { StreamManager } from '../electron/services/streamManager';
import type { KafkaMessageRecord, StreamBatchEvent } from '../shared/types';

function makeRecord(i: number): KafkaMessageRecord {
  return {
    id: `rec-${i}`,
    topic: 'orders',
    partition: 0,
    offset: String(i),
    timestamp: Date.now(),
    key: `k-${i}`,
    value: `v-${i}`,
    rawSizeBytes: 10,
    headers: {},
  };
}

describe('StreamManager', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('batches records and tracks droppedCount when exceeding 250 per tick', () => {
    const sent: StreamBatchEvent[] = [];
    const fakeWin = {
      isDestroyed: () => false,
      webContents: {
        send: (_channel: string, payload: StreamBatchEvent) => sent.push(payload),
      },
    } as unknown as BrowserWindow;

    const manager = new StreamManager(() => fakeWin);
    manager.start({ streamId: 's1', brokerId: 'b1', kind: 'kafka', target: 'orders' });

    for (let i = 0; i < 260; i++) {
      manager.pushRecord('s1', makeRecord(i));
    }

    vi.advanceTimersByTime(60);

    expect(sent).toHaveLength(1);
    expect(sent[0].records).toHaveLength(250);
    expect(sent[0].droppedCount).toBe(10);

    manager.stopAll();
  });
});
