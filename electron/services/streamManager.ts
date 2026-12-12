import type { BrowserWindow } from 'electron';
import { IPC_CHANNELS, type StreamStartPayload } from '../../shared/ipc';
import type { KafkaMessageRecord, RabbitMessageRecord, StreamBatchEvent } from '../../shared/types';

interface ActiveStream {
  payload: StreamStartPayload;
  buffer: Array<KafkaMessageRecord | RabbitMessageRecord>;
  droppedCount: number;
  flushTimer: NodeJS.Timeout;
  demoTimer?: NodeJS.Timeout;
}

const MAX_BUFFER_PER_TICK = 250;
const FLUSH_INTERVAL_MS = 50;

/**
 * Gerencia streams em tempo real com batching e backpressure.
 * Evita flood de eventos IPC individuais quando há alta vazão no Kafka ou RabbitMQ Live Spy.
 */
export class StreamManager {
  private streams = new Map<string, ActiveStream>();

  constructor(private readonly getWindow: () => BrowserWindow | null) {}

  public start(payload: StreamStartPayload): void {
    this.stop(payload.streamId);

    const flushTimer = setInterval(() => this.flush(payload.streamId), FLUSH_INTERVAL_MS);
    const active: ActiveStream = {
      payload,
      buffer: [],
      droppedCount: 0,
      flushTimer,
    };

    this.streams.set(payload.streamId, active);
  }

  public pushRecord(streamId: string, record: KafkaMessageRecord | RabbitMessageRecord): void {
    const active = this.streams.get(streamId);
    if (!active) return;

    if (active.buffer.length >= MAX_BUFFER_PER_TICK) {
      active.buffer.shift();
      active.droppedCount += 1;
    }
    active.buffer.push(record);
  }

  public stop(streamId: string): void {
    const active = this.streams.get(streamId);
    if (!active) return;
    clearInterval(active.flushTimer);
    if (active.demoTimer) clearInterval(active.demoTimer);
    this.streams.delete(streamId);
  }

  public stopAll(): void {
    for (const streamId of this.streams.keys()) {
      this.stop(streamId);
    }
  }

  private flush(streamId: string): void {
    const active = this.streams.get(streamId);
    if (!active || active.buffer.length === 0) return;

    const win = this.getWindow();
    if (!win || win.isDestroyed()) return;

    const batch: StreamBatchEvent = {
      streamId,
      brokerId: active.payload.brokerId,
      kind: active.payload.kind,
      droppedCount: active.droppedCount,
      records: active.buffer.splice(0, active.buffer.length),
    };
    active.droppedCount = 0;

    win.webContents.send(IPC_CHANNELS.STREAM_BATCH_EVENT, batch);
  }
}
