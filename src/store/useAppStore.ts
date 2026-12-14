import { create } from 'zustand';
import type { BrokerKind, BrokerProfile, ConnectionStatus } from '@shared/types';

export type KafkaTab =
  | 'overview'
  | 'brokers'
  | 'topics'
  | 'consumers'
  | 'acls'
  | 'schemas'
  | 'connect'
  | 'ksqldb'
  | 'utilities';

export type RabbitTab =
  | 'queues'
  | 'dlq'
  | 'livespy'
  | 'topology'
  | 'health'
  | 'utilities';

export type ThemeMode = 'dark' | 'light';

interface AppState {
  theme: ThemeMode;
  fontSize: number;
  activeModule: BrokerKind;
  brokers: BrokerProfile[];
  activeBrokerId: string | null;
  statuses: Record<string, ConnectionStatus>;
  connectionErrors: Record<string, string | undefined>;
  kafkaTab: KafkaTab;
  rabbitTab: RabbitTab;
  isNewConnectionOpen: boolean;
  editingBroker: BrokerProfile | null;

  toggleTheme: () => void;
  setTheme: (theme: ThemeMode) => void;
  setFontSize: (size: number) => void;
  setActiveModule: (module: BrokerKind) => void;
  setActiveBrokerId: (brokerId: string | null) => void;
  setKafkaTab: (tab: KafkaTab) => void;
  setRabbitTab: (tab: RabbitTab) => void;
  setNewConnectionOpen: (open: boolean, editBroker?: BrokerProfile | null) => void;
  loadBrokers: () => Promise<void>;
  saveBroker: (
    profile: BrokerProfile,
    secrets?: { password?: string; passphrase?: string; oauthSecret?: string },
  ) => Promise<void>;
  deleteBroker: (brokerId: string) => Promise<void>;
  connectBroker: (brokerId: string) => Promise<void>;
  disconnectBroker: (brokerId: string) => Promise<void>;
  setBrokerStatus: (brokerId: string, status: ConnectionStatus, error?: string) => void;
}

const DEMO_BROKERS: BrokerProfile[] = [
  {
    id: 'demo-kafka-local',
    name: 'Local Kafka (Docker/Native)',
    kind: 'kafka',
    environment: 'local',
    config: {
      kind: 'kafka',
      bootstrapServers: ['localhost:9092'],
      clientId: 'messagesmith-local',
      securityProtocol: 'PLAINTEXT',
      requestTimeoutMs: 10_000,
      connectionTimeoutMs: 5_000,
    },
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  },
  {
    id: 'demo-rabbit-local',
    name: 'Local RabbitMQ',
    kind: 'rabbitmq',
    environment: 'local',
    config: {
      kind: 'rabbitmq',
      amqpUrl: 'amqp://localhost:5672',
      managementUrl: 'http://localhost:15672',
      vhost: '/',
      username: 'guest',
      useAmqps: false,
      heartbeatSec: 30,
      requestTimeoutMs: 10_000,
    },
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  },
];

const initialTheme = ((): ThemeMode => {
  try {
    const saved = localStorage.getItem('messagesmith-theme');
    return saved === 'light' ? 'light' : 'dark';
  } catch {
    return 'dark';
  }
})();

const initialFontSize = ((): number => {
  try {
    const saved = Number(localStorage.getItem('messagesmith-font-size'));
    return Number.isFinite(saved) && saved >= 12 && saved <= 22 ? saved : 15;
  } catch {
    return 15;
  }
})();

export const useAppStore = create<AppState>((set, get) => ({
  theme: initialTheme,
  fontSize: initialFontSize,
  activeModule: 'kafka',
  brokers: [],
  activeBrokerId: null,
  statuses: {},
  connectionErrors: {},
  kafkaTab: 'overview',
  rabbitTab: 'queues',
  isNewConnectionOpen: false,
  editingBroker: null,

  toggleTheme: () => {
    const next: ThemeMode = get().theme === 'dark' ? 'light' : 'dark';
    get().setTheme(next);
  },

  setTheme: (theme) => {
    try {
      localStorage.setItem('messagesmith-theme', theme);
    } catch {
      // Ignora erro de storage
    }
    document.documentElement.setAttribute('data-theme', theme);
    set({ theme });
  },

  setFontSize: (size) => {
    const clamped = Math.min(22, Math.max(12, size));
    try {
      localStorage.setItem('messagesmith-font-size', String(clamped));
    } catch {
      // Ignora erro de storage
    }
    document.documentElement.style.setProperty('--app-font-size', `${clamped}px`);
    set({ fontSize: clamped });
  },

  setActiveModule: (module) => {
    const matching = get().brokers.find((b) => b.kind === module);
    set({ activeModule: module, activeBrokerId: matching?.id ?? null });
  },

  setActiveBrokerId: (brokerId) => {
    const broker = get().brokers.find((b) => b.id === brokerId);
    if (broker) {
      set({ activeBrokerId: brokerId, activeModule: broker.kind });
    } else {
      set({ activeBrokerId: brokerId });
    }
  },

  setKafkaTab: (kafkaTab) => set({ kafkaTab }),
  setRabbitTab: (rabbitTab) => set({ rabbitTab }),
  setNewConnectionOpen: (isNewConnectionOpen, editBroker = null) =>
    set({ isNewConnectionOpen, editingBroker: isNewConnectionOpen ? editBroker : null }),

  loadBrokers: async () => {
    const api = window.messagesmith;
    if (!api) {
      set({ brokers: DEMO_BROKERS, activeBrokerId: DEMO_BROKERS[0].id });
      return;
    }
    const list = await api.brokers.list();
    if (list.length === 0) {
      for (const seed of DEMO_BROKERS) {
        await api.brokers.save(seed);
      }
      set({ brokers: DEMO_BROKERS, activeBrokerId: DEMO_BROKERS[0].id });
      return;
    }
    const currentModule = get().activeModule;
    const first = list.find((b) => b.kind === currentModule) ?? list[0];
    set({ brokers: list, activeBrokerId: first?.id ?? null });
  },

  saveBroker: async (profile, secrets) => {
    const api = window.messagesmith;
    if (api) {
      const res = await api.brokers.save(profile, secrets);
      if (!res.ok || !res.data) return;
      profile = res.data;
    }
    const exists = get().brokers.some((b) => b.id === profile.id);
    const next = exists
      ? get().brokers.map((b) => (b.id === profile.id ? profile : b))
      : [...get().brokers, profile];
    set({ brokers: next, activeBrokerId: profile.id, activeModule: profile.kind });
  },

  deleteBroker: async (brokerId) => {
    await window.messagesmith?.brokers.delete(brokerId);
    const next = get().brokers.filter((b) => b.id !== brokerId);
    const active = get().activeBrokerId === brokerId ? (next[0]?.id ?? null) : get().activeBrokerId;
    set({ brokers: next, activeBrokerId: active });
  },

  connectBroker: async (brokerId) => {
    set((s) => ({
      statuses: { ...s.statuses, [brokerId]: 'connecting' },
      connectionErrors: { ...s.connectionErrors, [brokerId]: undefined },
    }));
    const api = window.messagesmith;
    if (!api) {
      set((s) => ({
        statuses: { ...s.statuses, [brokerId]: 'error' },
        connectionErrors: { ...s.connectionErrors, [brokerId]: 'Preload IPC indisponível' },
      }));
      return;
    }
    const res = await api.brokers.connect(brokerId);
    if (!res.ok) {
      set((s) => ({
        statuses: { ...s.statuses, [brokerId]: 'error' },
        connectionErrors: { ...s.connectionErrors, [brokerId]: res.error ?? 'Falha ao conectar' },
      }));
    } else {
      set((s) => ({
        statuses: { ...s.statuses, [brokerId]: 'connected' },
        connectionErrors: { ...s.connectionErrors, [brokerId]: undefined },
        activeBrokerId: brokerId,
      }));
    }
  },

  disconnectBroker: async (brokerId) => {
    await window.messagesmith?.brokers.disconnect(brokerId);
    set((s) => ({
      statuses: { ...s.statuses, [brokerId]: 'disconnected' },
      connectionErrors: { ...s.connectionErrors, [brokerId]: undefined },
    }));
  },

  setBrokerStatus: (brokerId, status, error) =>
    set((s) => ({
      statuses: { ...s.statuses, [brokerId]: status },
      connectionErrors: { ...s.connectionErrors, [brokerId]: error },
    })),
}));
