import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Server,
  MessageSquare,
  Users,
  Shield,
  FileCode2,
  Workflow,
  Terminal,
  Wrench,
  RefreshCw,
  Play,
  Square,
  Send,
  Plus,
  Trash2,
  RotateCcw,
  Activity,
  Download,
  Volume2,
  Star,
  Copy,
  Eraser,
} from 'lucide-react';
import { useAppStore, type KafkaTab } from '@/store/useAppStore';
import { PayloadViewer } from '@/components/common/PayloadViewer';
import { VirtualMessageTable } from '@/components/common/VirtualMessageTable';
import { SplitResizer, useResizablePane } from '@/components/common/SplitResizer';
import { SchemaRegistryTab } from '@/components/kafka/SchemaRegistryTab';
import { KafkaConnectTab } from '@/components/kafka/KafkaConnectTab';
import { KsqlDbTab } from '@/components/kafka/KsqlDbTab';
import type {
  AppLogEntry,
  BrokerProfile,
  DataMaskingRule,
  KafkaAclEntry,
  KafkaBrokerInfo,
  KafkaClusterOverview,
  KafkaConfigEntry,
  KafkaConsumerGroupSummary,
  KafkaConsumerOffsetRow,
  KafkaMessageRecord,
  KafkaTopicSummary,
  NetworkDiagnosticResult,
} from '@shared/types';

const KAFKA_TABS: Array<{ id: KafkaTab; label: string; icon: typeof Server }> = [
  { id: 'overview', label: 'Cluster Overview', icon: Server },
  { id: 'brokers', label: 'Brokers', icon: Activity },
  { id: 'topics', label: 'Tópicos & Mensagens', icon: MessageSquare },
  { id: 'consumers', label: 'Consumers & Offsets', icon: Users },
  { id: 'acls', label: 'ACLs', icon: Shield },
  { id: 'schemas', label: 'Schema Registry', icon: FileCode2 },
  { id: 'connect', label: 'Kafka Connect', icon: Workflow },
  { id: 'ksqldb', label: 'ksqlDB', icon: Terminal },
  { id: 'utilities', label: 'Rede & Utilitários', icon: Wrench },
];

function playStreamBeep() {
  try {
    const ctx = new AudioContext();
    const osc = ctx.createOscillator();
    const gain = ctx.createGain();
    osc.type = 'sine';
    osc.frequency.value = 880;
    gain.gain.value = 0.03;
    osc.connect(gain);
    gain.connect(ctx.destination);
    osc.start();
    osc.stop(ctx.currentTime + 0.06);
  } catch {
    // Ignora se AudioContext bloqueado
  }
}

export function KafkaWorkspace({ broker }: { broker: BrokerProfile }) {
  const { t } = useTranslation();
  const { kafkaTab, setKafkaTab, statuses, connectBroker } = useAppStore();
  const status = statuses[broker.id] ?? 'disconnected';

  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Cluster & Brokers
  const [overview, setOverview] = useState<KafkaClusterOverview | null>(null);
  const [brokers, setBrokers] = useState<KafkaBrokerInfo[]>([]);
  const [selectedNodeId, setSelectedNodeId] = useState<number | null>(null);
  const [brokerSubTab, setBrokerSubTab] = useState<'overview' | 'logdirs' | 'settings'>('settings');
  const [brokerConfigFilter, setBrokerConfigFilter] = useState('');
  const [brokerConfigs, setBrokerConfigs] = useState<KafkaConfigEntry[]>([]);
  const [editingCfgName, setEditingCfgName] = useState<string | null>(null);
  const [editingCfgValue, setEditingCfgValue] = useState('');

  // Tópicos & Mensagens
  const [topics, setTopics] = useState<KafkaTopicSummary[]>([]);
  const [selectedTopic, setSelectedTopic] = useState<string>('');
  const [newTopicName, setNewTopicName] = useState('');
  const [messages, setMessages] = useState<KafkaMessageRecord[]>([]);
  const [selectedMessage, setSelectedMessage] = useState<KafkaMessageRecord | null>(null);
  const { size: topicsWidth, updateSize: setTopicsWidth, resetSize: resetTopicsWidth } = useResizablePane(
    'messagesmith-kafka-topics-w',
    300,
    220,
    480,
  );
  const { size: msgTableHeight, updateSize: setMsgTableHeight, resetSize: resetMsgTableHeight } = useResizablePane(
    'messagesmith-kafka-table-h',
    260,
    140,
    520,
  );
  const { size: consumersLeftWidth, updateSize: setConsumersLeftWidth, resetSize: resetConsumersLeftWidth } =
    useResizablePane('messagesmith-kafka-consumers-w', 420, 260, 800);
  const { size: utilitiesLeftWidth, updateSize: setUtilitiesLeftWidth, resetSize: resetUtilitiesLeftWidth } =
    useResizablePane('messagesmith-kafka-utilities-w', 520, 300, 900);
  const [textFilter, setTextFilter] = useState('');
  const [applyMasking, setApplyMasking] = useState(true);
  const [streaming, setStreaming] = useState(false);
  const [soundAlert, setSoundAlert] = useState(false);

  // Data Masking & Preferências Globais
  const [maskingRules, setMaskingRules] = useState<DataMaskingRule[]>([]);
  const [newMaskPath, setNewMaskPath] = useState('$.password');
  const [globalTimeoutMs, setGlobalTimeoutMs] = useState(10_000);
  const [proxyUrl, setProxyUrl] = useState('');
  const [favoriteTopics, setFavoriteTopics] = useState<string[]>(() => {
    try {
      return JSON.parse(localStorage.getItem('messagesmith-fav-topics') ?? '[]') as string[];
    } catch {
      return [];
    }
  });

  // Produtor
  const [prodPartition, setProdPartition] = useState<string>('');
  const [prodKey, setProdKey] = useState('');
  const [prodKeyNull, setProdKeyNull] = useState(false);
  const [prodValue, setProdValue] = useState('{"id":"{{uuid}}","seq":{{counter}},"ts":"{{now}}"}');
  const [prodHeaders, setProdHeaders] = useState<Array<{ key: string; value: string }>>([]);
  const [prodBatch, setProdBatch] = useState(1);
  const [prodTokens, setProdTokens] = useState(true);
  const [prodFeedback, setProdFeedback] = useState<string | null>(null);
  const producerRef = useRef<HTMLDivElement>(null);
  const filterInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k' && kafkaTab === 'topics') {
        e.preventDefault();
        filterInputRef.current?.focus();
        filterInputRef.current?.select();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [kafkaTab]);

  // Consumers
  const [consumers, setConsumers] = useState<KafkaConsumerGroupSummary[]>([]);
  const [selectedGroup, setSelectedGroup] = useState<string>('');
  const [groupOffsets, setGroupOffsets] = useState<KafkaConsumerOffsetRow[]>([]);
  const [customResetOffset, setCustomResetOffset] = useState('');

  // ACLs
  const [acls, setAcls] = useState<KafkaAclEntry[]>([]);
  const [aclPrincipal, setAclPrincipal] = useState('User:app-service');
  const [aclResource, setAclResource] = useState('*');
  const [aclOp, setAclOp] = useState<KafkaAclEntry['operation']>('READ');

  // Rede & Logs
  const [diagHost, setDiagHost] = useState('localhost');
  const [diagPort, setDiagPort] = useState(9092);
  const [diagTls, setDiagTls] = useState(false);
  const [diagResult, setDiagResult] = useState<NetworkDiagnosticResult | null>(null);
  const [logs, setLogs] = useState<AppLogEntry[]>([]);

  const loadOverview = async () => {
    const api = window.messagesmith;
    if (!api) return;
    setLoading(true);
    setError(null);
    const [ovRes, brRes] = await Promise.all([
      api.kafka.getClusterOverview(broker.id),
      api.kafka.listBrokers(broker.id),
    ]);
    if (ovRes.ok && ovRes.data) setOverview(ovRes.data);
    else setError(ovRes.error ?? 'Erro ao carregar overview');
    if (brRes.ok && brRes.data) setBrokers(brRes.data);
    setLoading(false);
  };

  const loadTopics = async () => {
    const api = window.messagesmith;
    if (!api) return;
    setLoading(true);
    setError(null);
    const res = await api.kafka.listTopics(broker.id);
    if (res.ok && res.data) {
      setTopics(res.data);
      if (!selectedTopic && res.data.length > 0) setSelectedTopic(res.data[0].name);
    } else {
      setError(res.error ?? 'Erro ao listar tópicos');
    }
    setLoading(false);
  };

  const loadConsumers = async () => {
    const api = window.messagesmith;
    if (!api) return;
    setLoading(true);
    setError(null);
    const res = await api.kafka.listConsumers(broker.id);
    if (res.ok && res.data) setConsumers(res.data);
    else setError(res.error ?? 'Erro ao listar consumers');
    setLoading(false);
  };

  const loadAcls = async () => {
    const api = window.messagesmith;
    if (!api) return;
    setLoading(true);
    setError(null);
    const res = await api.kafka.listAcls(broker.id);
    if (res.ok && res.data) setAcls(res.data);
    else setError(res.error ?? 'Erro ao listar ACLs');
    setLoading(false);
  };

  useEffect(() => {
    setError(null);
    if (status !== 'connected') {
      setOverview(null);
      setBrokers([]);
      setTopics([]);
      setMessages([]);
      setConsumers([]);
      setGroupOffsets([]);
      setAcls([]);
      if (kafkaTab === 'utilities') {
        void window.messagesmith?.prefs.listLogs().then(setLogs);
        void window.messagesmith?.prefs.get().then((p) => {
          setMaskingRules(p.dataMaskingRules);
          setGlobalTimeoutMs(p.globalRequestTimeoutMs);
          setProxyUrl(p.proxyUrl ?? '');
        });
      }
      return;
    }

    if (kafkaTab === 'overview' || kafkaTab === 'brokers') void loadOverview();
    else if (kafkaTab === 'topics') void loadTopics();
    else if (kafkaTab === 'consumers') void loadConsumers();
    else if (kafkaTab === 'acls') void loadAcls();
    else if (kafkaTab === 'utilities') {
      void window.messagesmith?.prefs.listLogs().then(setLogs);
      void window.messagesmith?.prefs.get().then((p) => {
        setMaskingRules(p.dataMaskingRules);
        setGlobalTimeoutMs(p.globalRequestTimeoutMs);
        setProxyUrl(p.proxyUrl ?? '');
      });
    }
  }, [broker.id, kafkaTab, status]);

  useEffect(() => {
    const unsub = window.messagesmith?.streams.onBatch((batch) => {
      if (batch.brokerId === broker.id && batch.kind === 'kafka') {
        if (soundAlert && batch.records.length > 0) playStreamBeep();
        setMessages((prev) => [...(batch.records as KafkaMessageRecord[]), ...prev].slice(0, 500));
      }
    });
    return () => unsub?.();
  }, [broker.id, soundAlert]);

  const handleQueryMessages = async () => {
    if (!selectedTopic || !window.messagesmith) return;
    setLoading(true);
    setError(null);
    const res = await window.messagesmith.kafka.queryMessages(broker.id, {
      topic: selectedTopic,
      mode: 'latest',
      textFilter: textFilter || undefined,
      keyDeserializer: 'string',
      valueDeserializer: 'string',
      pageSize: 50,
      applyDataMasking: applyMasking,
    });
    if (res.ok && res.data) setMessages(res.data);
    else setError(res.error ?? 'Erro ao consultar mensagens');
    setLoading(false);
  };

  const handleExportDump = () => {
    if (messages.length === 0) return;
    const jsonl = messages.map((m) => JSON.stringify(m)).join('\n');
    const blob = new Blob([jsonl], { type: 'application/x-ndjson' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `${selectedTopic || 'topic'}-dump.jsonl`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const handleToggleStream = async () => {
    if (!selectedTopic || !window.messagesmith) return;
    const streamId = `kafka-${broker.id}`;
    if (streaming) {
      await window.messagesmith.streams.stop(streamId);
      setStreaming(false);
    } else {
      const res = await window.messagesmith.streams.start({
        streamId,
        brokerId: broker.id,
        kind: 'kafka',
        target: selectedTopic,
        filterText: textFilter || undefined,
      });
      if (res.ok) setStreaming(true);
      else setError(res.error ?? 'Falha ao iniciar stream');
    }
  };

  const handleProduce = async () => {
    if (!selectedTopic || !window.messagesmith) return;
    setProdFeedback(null);
    const parsedPartition = prodPartition.trim() === '' ? undefined : Number(prodPartition);
    const res = await window.messagesmith.kafka.produceMessages(broker.id, {
      topic: selectedTopic,
      partition: Number.isFinite(parsedPartition) ? parsedPartition : undefined,
      key: prodKeyNull ? null : prodKey,
      value: prodValue,
      headers: prodHeaders.filter((h) => h.key.trim().length > 0),
      keySerializer: 'string',
      valueSerializer: 'string',
      batchCount: prodBatch,
      enableDynamicTokens: prodTokens,
    });
    if (res.ok && res.data) {
      setProdFeedback(`Enviadas ${res.data.sentCount} mensagem(ns) em ${res.data.durationMs}ms.`);
    } else {
      setError(res.error ?? 'Falha ao produzir mensagem');
    }
  };

  const handleLoadIntoProducer = (m: KafkaMessageRecord) => {
    setProdPartition(String(m.partition));
    if (m.key === null) {
      setProdKeyNull(true);
      setProdKey('');
    } else {
      setProdKeyNull(false);
      setProdKey(m.key);
    }
    setProdValue(m.value ?? '');
    setProdHeaders(
      Object.entries(m.headers).map(([key, value]) => ({ key, value: value ?? '' })),
    );
  };

  const handleCreateTopic = async () => {
    if (!newTopicName.trim() || !window.messagesmith) return;
    const res = await window.messagesmith.kafka.createTopic(broker.id, {
      name: newTopicName.trim(),
      partitions: 3,
      replicationFactor: 1,
    });
    if (res.ok) {
      setNewTopicName('');
      void loadTopics();
    } else {
      setError(res.error ?? 'Erro ao criar tópico');
    }
  };

  const handleDeleteTopic = async (name: string) => {
    if (!window.messagesmith) return;
    const res = await window.messagesmith.kafka.deleteTopic(broker.id, name);
    if (res.ok) void loadTopics();
    else setError(res.error ?? 'Erro ao deletar tópico');
  };

  const handleToggleFavorite = (name: string) => {
    const next = favoriteTopics.includes(name)
      ? favoriteTopics.filter((t) => t !== name)
      : [...favoriteTopics, name];
    setFavoriteTopics(next);
    localStorage.setItem('messagesmith-fav-topics', JSON.stringify(next));
  };

  const handleCloneTopic = async () => {
    if (!selectedTopic || !window.messagesmith) return;
    const target = `${selectedTopic}-clone`;
    const res = await window.messagesmith.kafka.cloneTopic(broker.id, selectedTopic, target);
    if (res.ok) void loadTopics();
    else setError(res.error ?? 'Erro ao clonar tópico');
  };

  const handleClearTopic = async () => {
    if (!selectedTopic || !window.messagesmith) return;
    const res = await window.messagesmith.kafka.clearTopic(broker.id, selectedTopic);
    if (res.ok) {
      setMessages([]);
      void loadTopics();
    } else {
      setError(res.error ?? 'Erro ao limpar tópico');
    }
  };

  const handleRecreateTopic = async () => {
    if (!selectedTopic || !window.messagesmith) return;
    const res = await window.messagesmith.kafka.recreateTopic(broker.id, selectedTopic);
    if (res.ok) {
      setMessages([]);
      void loadTopics();
    } else {
      setError(res.error ?? 'Erro ao recriar tópico');
    }
  };

  const handleSaveGlobalPrefs = async () => {
    await window.messagesmith?.prefs.update({
      globalRequestTimeoutMs: globalTimeoutMs,
      proxyUrl: proxyUrl.trim() || undefined,
    });
  };

  const handleResetPrefs = async () => {
    const prefs = await window.messagesmith?.prefs.update({
      globalRequestTimeoutMs: 10_000,
      proxyUrl: undefined,
      dataMaskingRules: [],
    });
    if (prefs) {
      setGlobalTimeoutMs(prefs.globalRequestTimeoutMs);
      setProxyUrl('');
      setMaskingRules([]);
    }
  };

  const handleSelectGroup = async (groupId: string) => {
    setSelectedGroup(groupId);
    const res = await window.messagesmith?.kafka.getConsumerOffsets(broker.id, groupId);
    if (res?.ok && res.data) setGroupOffsets(res.data);
  };

  const handleResetOffsets = async (strategy: 'earliest' | 'latest' | 'offset') => {
    if (!selectedGroup || groupOffsets.length === 0 || !window.messagesmith) return;
    if (strategy === 'offset' && !customResetOffset.trim()) return;
    const topic = groupOffsets[0].topic;
    const res = await window.messagesmith.kafka.resetConsumerOffsets(broker.id, {
      groupId: selectedGroup,
      topic,
      partitions: [],
      strategy,
      targetOffset: strategy === 'offset' ? customResetOffset.trim() : undefined,
    });
    if (res.ok) void handleSelectGroup(selectedGroup);
    else setError(res.error ?? 'Falha ao resetar offsets');
  };

  const handleDeleteGroup = async (groupId: string) => {
    const res = await window.messagesmith?.kafka.deleteConsumerGroup(broker.id, groupId);
    if (res?.ok) {
      if (selectedGroup === groupId) {
        setSelectedGroup('');
        setGroupOffsets([]);
      }
      void loadConsumers();
    } else if (res && !res.ok) {
      setError(res.error ?? 'Falha ao excluir consumer group');
    }
  };

  const handleSelectBrokerNode = async (nodeId: number) => {
    setSelectedNodeId(nodeId);
    const res = await window.messagesmith?.kafka.listBrokerConfigs(broker.id, nodeId);
    if (res?.ok && res.data) setBrokerConfigs(res.data);
    else if (res && !res.ok) setError(res.error ?? 'Falha ao listar configs do broker');
  };

  const handleSaveBrokerConfig = async (name: string) => {
    if (selectedNodeId === null || !window.messagesmith) return;
    const res = await window.messagesmith.kafka.alterBrokerConfig(broker.id, selectedNodeId, {
      name,
      value: editingCfgValue,
    });
    if (res.ok) {
      setEditingCfgName(null);
      void handleSelectBrokerNode(selectedNodeId);
    } else {
      setError(res.error ?? 'Falha ao alterar configuração do broker');
    }
  };

  const handleDeleteAcl = async (acl: KafkaAclEntry) => {
    const res = await window.messagesmith?.kafka.deleteAcl(broker.id, acl);
    if (res?.ok) void loadAcls();
    else if (res && !res.ok) setError(res.error ?? 'Falha ao excluir ACL');
  };

  const handleCreateAcl = async () => {
    if (!window.messagesmith) return;
    const res = await window.messagesmith.kafka.createAcl(broker.id, {
      resourceType: 'TOPIC',
      resourceName: aclResource || '*',
      patternType: 'LITERAL',
      principal: aclPrincipal,
      host: '*',
      operation: aclOp,
      permissionType: 'ALLOW',
    });
    if (res.ok) void loadAcls();
    else setError(res.error ?? 'Falha ao criar ACL');
  };

  const handleAddMaskRule = async () => {
    if (!newMaskPath.trim() || !window.messagesmith) return;
    const updated: DataMaskingRule[] = [
      ...maskingRules,
      {
        id: `mask-${Date.now()}`,
        name: newMaskPath.trim(),
        fieldPaths: [newMaskPath.trim()],
        strategy: 'redact',
        enabled: true,
      },
    ];
    const prefs = await window.messagesmith.prefs.update({ dataMaskingRules: updated });
    setMaskingRules(prefs.dataMaskingRules);
    setNewMaskPath('');
  };

  const handleRemoveMaskRule = async (id: string) => {
    if (!window.messagesmith) return;
    const updated = maskingRules.filter((r) => r.id !== id);
    const prefs = await window.messagesmith.prefs.update({ dataMaskingRules: updated });
    setMaskingRules(prefs.dataMaskingRules);
  };

  const handleDiagnose = async () => {
    const res = await window.messagesmith?.prefs.diagnoseNetwork(diagHost, diagPort, diagTls);
    if (res) setDiagResult(res);
  };

  return (
    <div className="flex flex-1 flex-col overflow-hidden bg-shell">
      <nav className="flex items-center gap-1 overflow-x-auto border-b border-line bg-panel/70 px-4 py-2">
        {KAFKA_TABS.map((tab) => {
          const Icon = tab.icon;
          const active = kafkaTab === tab.id;
          return (
            <button
              key={tab.id}
              type="button"
              onClick={() => setKafkaTab(tab.id)}
              className={`flex shrink-0 items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium transition-colors ${
                active
                  ? 'bg-elevated text-brand ring-1 ring-brand/40'
                  : 'text-fg-muted hover:bg-hover hover:text-fg'
              }`}
            >
              <Icon className="h-3.5 w-3.5" />
              {t(`kafka.tabs.${tab.id}`)}
            </button>
          );
        })}
      </nav>

      <div className="flex-1 overflow-hidden">
        <div className="flex h-full w-full flex-col">
          {status !== 'connected' && kafkaTab !== 'utilities' ? (
            <div className="flex h-full flex-col items-center justify-center bg-panel p-10 text-center">
              <h2 className="text-sm font-semibold text-fg">{broker.name}</h2>
              <p className="mt-1 font-mono text-xs text-fg-muted">
                Status: {status.toUpperCase()} — {t('kafka.connectPrompt')}
              </p>
              <button
                type="button"
                disabled={status === 'connecting'}
                onClick={() => void connectBroker(broker.id)}
                className="mt-4 rounded-lg bg-brand px-4 py-2 text-xs font-semibold text-white shadow-brand hover:bg-brand-hover disabled:opacity-50"
              >
                {status === 'connecting' ? t('sidebar.connecting') : t('kafka.connectButton')}
              </button>
            </div>
          ) : (
            <>
          {error && (
            <div className="rounded-lg border border-danger/40 bg-danger/10 px-4 py-2.5 text-xs text-danger">
              {error}
            </div>
          )}

          {kafkaTab === 'overview' && (
            <div className="flex h-full flex-col overflow-y-auto bg-panel">
              <div className="flex items-center justify-between border-b border-line p-3">
                <div>
                  <h2 className="text-sm font-semibold text-fg">{broker.name}</h2>
                  <p className="font-mono text-xs text-fg-muted">
                    Cluster ID: {overview?.clusterId ?? '—'} • Status: {status.toUpperCase()}
                  </p>
                </div>
                <button
                  type="button"
                  onClick={() => void loadOverview()}
                  disabled={loading}
                  className="flex items-center gap-1.5 rounded-lg border border-line bg-elevated px-3 py-1.5 text-xs text-fg hover:bg-hover"
                >
                  <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
                  {t('kafka.refreshCluster')}
                </button>
              </div>

              {overview && (
                <>
                  <div className="grid grid-cols-2 gap-3 md:grid-cols-4 lg:grid-cols-8">
                    {[
                      { label: 'Status', val: status === 'connected' ? 'online' : status },
                      { label: 'Brokers', val: overview.brokerCount },
                      { label: 'Active Controller', val: overview.controllerId },
                      { label: 'Topics', val: overview.topicCount },
                      { label: 'Partitions', val: overview.partitionCount },
                      { label: 'URP', val: overview.underReplicatedPartitions },
                      {
                        label: 'In-sync Replicas',
                        val: (() => {
                          const f = overview.enabledFeatures.find((x) => x.name === 'In-Sync Replicas');
                          return f ? `${f.minVersion} of ${f.maxVersion}` : String(overview.replicaCount);
                        })(),
                      },
                      { label: 'Offline Partitions', val: overview.offlinePartitions },
                    ].map((m) => (
                      <div key={m.label} className="border border-line bg-panel p-3">
                        <div className="text-[11px] text-fg-muted">{m.label}</div>
                        <div className="mt-1 font-mono text-base font-semibold text-fg">{m.val}</div>
                      </div>
                    ))}
                  </div>

                  <div className="border-b border-line bg-panel p-3">
                    <h3 className="mb-3 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                      Features Enabled / Configured
                    </h3>
                    <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-3 lg:grid-cols-6">
                      {overview.enabledFeatures
                        .filter((f) => f.name !== 'In-Sync Replicas')
                        .map((f) => {
                          const enabled = f.minVersion > 0;
                          return (
                            <div key={f.name} className="rounded-lg border border-line bg-shell p-2.5">
                              <div className="text-[11px] text-fg-muted">{f.name}</div>
                              <div className={`mt-0.5 font-mono text-xs font-semibold ${enabled ? 'text-ok' : 'text-fg-subtle'}`}>
                                {enabled ? 'Yes' : 'No'}
                              </div>
                            </div>
                          );
                        })}
                    </div>
                  </div>
                </>
              )}

              <div className="flex-1 bg-panel p-3">
                <h3 className="mb-2 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  MessageSmith Cluster Configuration
                </h3>
                <PayloadViewer
                  value={JSON.stringify(
                    {
                      name: broker.name,
                      environment: broker.environment,
                      ...broker.config,
                      sasl:
                        broker.config.kind === 'kafka' && broker.config.sasl
                          ? { ...broker.config.sasl, passwordRef: broker.config.sasl.passwordRef ? '******' : undefined }
                          : undefined,
                    },
                    null,
                    2,
                  )}
                />
              </div>
            </div>
          )}

          {kafkaTab === 'brokers' && (
            <div className="flex h-full flex-col overflow-y-auto bg-panel">
              <div className="flex items-center justify-between border-b border-line p-3">
                <h2 className="text-sm font-semibold text-fg">Brokers Overview — {broker.name}</h2>
                <button
                  type="button"
                  onClick={() => void loadOverview()}
                  disabled={loading}
                  className="flex items-center gap-1.5 rounded-lg border border-line bg-elevated px-3 py-1.5 text-xs text-fg hover:bg-hover"
                >
                  <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
                  {t('kafka.refreshBrokers')}
                </button>
              </div>

              {overview && (
                <div className="grid grid-cols-2 gap-3 md:grid-cols-6">
                  {[
                    { label: 'Brokers', val: overview.brokerCount },
                    { label: 'Active Controller', val: overview.controllerId },
                    { label: 'Online Partitions', val: `${overview.partitionCount - overview.offlinePartitions} of ${overview.partitionCount}` },
                    { label: 'URP', val: overview.underReplicatedPartitions },
                    { label: 'In-sync Replicas', val: brokers.reduce((s, b) => s + b.inSyncReplicas, 0) },
                    { label: 'Out-of-sync', val: brokers.reduce((s, b) => s + b.outOfSyncReplicas, 0) },
                  ].map((m) => (
                    <div key={m.label} className="border border-line bg-panel p-3">
                      <div className="text-[11px] text-fg-muted">{m.label}</div>
                      <div className="mt-1 font-mono text-base font-semibold text-fg">{m.val}</div>
                    </div>
                  ))}
                </div>
              )}

              <div className="flex-1 bg-panel p-3">
                <h3 className="mb-3 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  Lista de Brokers (clique em uma linha para inspecionar Log Dirs e Settings)
                </h3>
                {brokers.length === 0 ? (
                  <p className="text-xs text-fg-muted">Nenhum broker listado.</p>
                ) : (
                  <table className="w-full text-left text-xs">
                    <thead className="border-b border-line text-fg-muted">
                      <tr>
                        <th className="py-2">Broker ID</th>
                        <th className="py-2">Host</th>
                        <th className="py-2">Porta</th>
                        <th className="py-2">Controller</th>
                        <th className="py-2">In-Sync</th>
                        <th className="py-2">Out-of-Sync</th>
                        <th className="py-2">Storage Dirs</th>
                        <th className="py-2">Status</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-line font-mono">
                      {brokers.map((b) => (
                        <tr
                          key={b.nodeId}
                          onClick={() => void handleSelectBrokerNode(b.nodeId)}
                          className={`cursor-pointer hover:bg-hover/60 ${
                            selectedNodeId === b.nodeId ? 'bg-elevated' : ''
                          }`}
                        >
                          <td className="py-2 font-semibold text-fg">{b.nodeId}</td>
                          <td className="py-2 text-fg">{b.host}</td>
                          <td className="py-2 text-fg">{b.port}</td>
                          <td className="py-2 text-brand">{b.isController ? 'SIM' : '—'}</td>
                          <td className="py-2 text-ok">{b.inSyncReplicas}</td>
                          <td className={`py-2 ${b.outOfSyncReplicas > 0 ? 'text-danger' : 'text-fg-muted'}`}>
                            {b.outOfSyncReplicas}
                          </td>
                          <td className="py-2 text-fg-muted">{b.logDirs.length}</td>
                          <td className="py-2 text-ok">{b.status}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </div>

              {selectedNodeId !== null && (
                <div className="border-b border-line bg-panel p-3">
                  <div className="mb-3 flex flex-wrap items-center justify-between gap-2 border-b border-line pb-2">
                    <div className="flex items-center gap-2">
                      <span className="text-xs font-semibold uppercase tracking-wider text-fg-muted">
                        Broker #{selectedNodeId}
                      </span>
                      {(['overview', 'logdirs', 'settings'] as const).map((sub) => (
                        <button
                          key={sub}
                          type="button"
                          onClick={() => setBrokerSubTab(sub)}
                          className={`rounded px-2.5 py-1 text-xs font-medium ${
                            brokerSubTab === sub
                              ? 'bg-elevated text-brand ring-1 ring-brand/40'
                              : 'text-fg-muted hover:text-fg'
                          }`}
                        >
                          {sub === 'overview' ? 'Overview' : sub === 'logdirs' ? 'Log Dirs' : 'Settings'}
                        </button>
                      ))}
                    </div>
                    {brokerSubTab === 'settings' && (
                      <input
                        type="text"
                        value={brokerConfigFilter}
                        onChange={(e) => setBrokerConfigFilter(e.target.value)}
                        placeholder="Filtrar config (ex.: log.retention)..."
                        className="w-64 rounded-lg border border-line bg-shell px-2.5 py-1 font-mono text-xs text-fg"
                      />
                    )}
                  </div>

                  {brokerSubTab === 'overview' && (() => {
                    const b = brokers.find((x) => x.nodeId === selectedNodeId);
                    if (!b) return null;
                    return (
                      <div className="grid grid-cols-2 gap-3 font-mono text-xs md:grid-cols-4">
                        <div className="rounded border border-line bg-shell p-2.5">Host: {b.host}:{b.port}</div>
                        <div className="rounded border border-line bg-shell p-2.5">Controller: {b.isController ? 'Yes' : 'No'}</div>
                        <div className="rounded border border-line bg-shell p-2.5 text-ok">In-Sync: {b.inSyncReplicas}</div>
                        <div className="rounded border border-line bg-shell p-2.5">Out-of-Sync: {b.outOfSyncReplicas}</div>
                      </div>
                    );
                  })()}

                  {brokerSubTab === 'logdirs' && (() => {
                    const b = brokers.find((x) => x.nodeId === selectedNodeId);
                    if (!b || b.logDirs.length === 0) {
                      return <p className="text-xs text-fg-muted">Nenhum diretório de storage reportado.</p>;
                    }
                    return (
                      <div className="space-y-1.5 font-mono text-xs">
                        {b.logDirs.map((d) => (
                          <div key={d.path} className="rounded border border-line bg-shell px-3 py-2 text-fg">
                            {d.path}
                          </div>
                        ))}
                      </div>
                    );
                  })()}

                  {brokerSubTab === 'settings' && (
                    <div className="max-h-72 overflow-y-auto">
                      <table className="w-full text-left font-mono text-[11px]">
                        <thead className="border-b border-line text-fg-muted">
                          <tr>
                            <th className="py-1.5">Config</th>
                            <th className="py-1.5">Valor</th>
                            <th className="py-1.5">Source</th>
                            <th className="py-1.5 text-right">Ação</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-line">
                          {brokerConfigs
                            .filter((c) => !brokerConfigFilter || c.name.toLowerCase().includes(brokerConfigFilter.toLowerCase()))
                            .map((c) => (
                              <tr key={c.name}>
                                <td className="py-1.5 text-fg">{c.name}</td>
                                <td className="py-1.5 text-fg-muted">
                                  {editingCfgName === c.name ? (
                                    <input
                                      type="text"
                                      value={editingCfgValue}
                                      onChange={(e) => setEditingCfgValue(e.target.value)}
                                      className="w-full rounded border border-brand bg-shell px-2 py-0.5 text-fg"
                                    />
                                  ) : c.isSensitive ? (
                                    '••••••'
                                  ) : (
                                    (c.value ?? 'null')
                                  )}
                                </td>
                                <td className="py-1.5 text-fg-subtle">{c.source}</td>
                                <td className="py-1.5 text-right">
                                  {!c.isReadOnly &&
                                    (editingCfgName === c.name ? (
                                      <button
                                        type="button"
                                        onClick={() => void handleSaveBrokerConfig(c.name)}
                                        className="rounded bg-brand px-2 py-0.5 text-white"
                                      >
                                        Salvar
                                      </button>
                                    ) : (
                                      <button
                                        type="button"
                                        onClick={() => {
                                          setEditingCfgName(c.name);
                                          setEditingCfgValue(c.value ?? '');
                                        }}
                                        className="rounded border border-line bg-elevated px-2 py-0.5 text-fg hover:bg-hover"
                                      >
                                        Editar
                                      </button>
                                    ))}
                                </td>
                              </tr>
                            ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>
              )}
            </div>
          )}

          {kafkaTab === 'topics' && (
            <div className="flex h-full flex-1 flex-col overflow-hidden xl:flex-row">
              <div
                style={{ width: `${topicsWidth}px` }}
                className="flex w-full shrink-0 flex-col overflow-hidden bg-panel p-3 xl:h-full xl:w-auto"
              >
                <div className="mb-3 flex items-center justify-between">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">{t('kafka.topics')}</h3>
                  <button
                    type="button"
                    onClick={() => void loadTopics()}
                    className="rounded p-1 text-fg-muted hover:bg-hover hover:text-fg"
                  >
                    <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
                  </button>
                </div>

                <div className="mb-3 flex gap-1.5">
                  <input
                    type="text"
                    value={newTopicName}
                    onChange={(e) => setNewTopicName(e.target.value)}
                    placeholder="novo-topico"
                    className="flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
                  />
                  <button
                    type="button"
                    onClick={() => void handleCreateTopic()}
                    className="flex items-center gap-1 rounded-lg bg-brand px-2.5 py-1.5 text-xs font-medium text-white hover:bg-brand-hover"
                  >
                    <Plus className="h-3.5 w-3.5" />
                  </button>
                </div>

                <div className="min-h-0 flex-1 space-y-1 overflow-y-auto">
                  {[...topics]
                    .sort((a, b) => Number(favoriteTopics.includes(b.name)) - Number(favoriteTopics.includes(a.name)))
                    .map((t) => {
                      const isFav = favoriteTopics.includes(t.name);
                      return (
                        <div
                          key={t.name}
                          onClick={() => setSelectedTopic(t.name)}
                          className={`group flex cursor-pointer items-center justify-between rounded-lg px-2.5 py-2 text-xs ${
                            selectedTopic === t.name
                              ? 'bg-elevated text-brand ring-1 ring-brand/40'
                              : 'text-fg hover:bg-hover'
                          }`}
                        >
                          <div className="min-w-0">
                            <div className="truncate font-mono font-medium">{t.name}</div>
                            <div className="text-[10px] text-fg-muted">
                              {t.partitionCount}p • RF {t.replicationFactor} • ~{t.messageCountEstimate} msgs
                            </div>
                          </div>
                          <div className="flex items-center gap-0.5">
                            <button
                              type="button"
                              onClick={(e) => {
                                e.stopPropagation();
                                handleToggleFavorite(t.name);
                              }}
                              className={`rounded p-1 ${isFav ? 'text-brand' : 'text-fg-subtle opacity-0 group-hover:opacity-100'}`}
                            >
                              <Star className={`h-3.5 w-3.5 ${isFav ? 'fill-current' : ''}`} />
                            </button>
                            <button
                              type="button"
                              onClick={(e) => {
                                e.stopPropagation();
                                void handleDeleteTopic(t.name);
                              }}
                              className="rounded p-1 text-fg-subtle opacity-0 hover:text-danger group-hover:opacity-100"
                            >
                              <Trash2 className="h-3.5 w-3.5" />
                            </button>
                          </div>
                        </div>
                      );
                    })}
                </div>

                {selectedTopic && (
                  <div className="mt-3 flex flex-wrap gap-1.5 border-t border-line pt-3 text-[11px]">
                    <button
                      type="button"
                      onClick={() => void handleCloneTopic()}
                      className="flex items-center gap-1 rounded border border-line bg-elevated px-2 py-1 text-fg hover:bg-hover"
                    >
                      <Copy className="h-3 w-3" /> {t('kafka.clone')}
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleClearTopic()}
                      className="flex items-center gap-1 rounded border border-line bg-elevated px-2 py-1 text-fg hover:bg-hover"
                    >
                      <Eraser className="h-3 w-3" /> {t('kafka.clear')}
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleRecreateTopic()}
                      className="flex items-center gap-1 rounded border border-line bg-elevated px-2 py-1 text-danger hover:bg-hover"
                    >
                      <RotateCcw className="h-3 w-3" /> {t('kafka.recreate')}
                    </button>
                  </div>
                )}
              </div>

              <div className="hidden xl:flex">
                <SplitResizer
                  direction="vertical"
                  currentSize={topicsWidth}
                  onResize={setTopicsWidth}
                  onReset={resetTopicsWidth}
                />
              </div>

              <div className="flex min-w-0 flex-1 flex-col overflow-hidden bg-shell">
                {selectedTopic && (
                  <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 border-b border-line bg-panel px-4 py-2">
                    <span className="font-mono text-xs font-semibold text-fg">{selectedTopic}</span>
                    <div className="flex flex-wrap items-center gap-2 text-xs">
                      <button
                        type="button"
                        onClick={() => void handleClearTopic()}
                        className="flex items-center gap-1.5 rounded-lg border border-line bg-elevated px-3 py-1.5 font-medium text-fg hover:bg-hover"
                      >
                        <Eraser className="h-3.5 w-3.5" /> Empty Topic
                      </button>
                      <button
                        type="button"
                        onClick={() => void handleCloneTopic()}
                        className="flex items-center gap-1.5 rounded-lg border border-line bg-elevated px-3 py-1.5 font-medium text-fg hover:bg-hover"
                      >
                        <Copy className="h-3.5 w-3.5" /> Copy Topic
                      </button>
                      <button
                        type="button"
                        onClick={() => void handleToggleStream()}
                        className={`flex items-center gap-1.5 rounded-lg border px-3 py-1.5 font-medium ${
                          streaming
                            ? 'border-danger bg-danger/15 text-danger'
                            : 'border-line bg-elevated text-fg hover:bg-hover'
                        }`}
                      >
                        {streaming ? <Square className="h-3.5 w-3.5" /> : <Play className="h-3.5 w-3.5" />}
                        {streaming ? 'Stop Tail' : 'Live Tail'}
                      </button>
                      <button
                        type="button"
                        onClick={() => producerRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' })}
                        className="flex items-center gap-1.5 rounded-lg bg-brand-blue px-3 py-1.5 font-semibold text-white hover:opacity-95"
                      >
                        <Plus className="h-3.5 w-3.5" /> Produce to topic
                      </button>
                    </div>
                  </div>
                )}

                <div className="flex min-h-0 flex-1 flex-col overflow-hidden border-b border-line bg-panel p-3">
                  <div className="mb-3 flex shrink-0 flex-wrap items-center gap-2">
                    <input
                      ref={filterInputRef}
                      type="text"
                      value={textFilter}
                      onChange={(e) => setTextFilter(e.target.value)}
                      placeholder={t('kafka.filterPlaceholder')}
                      className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 text-xs text-fg focus:border-brand focus:outline-none"
                    />
                    <button
                      type="button"
                      onClick={() => void handleQueryMessages()}
                      disabled={!selectedTopic || loading}
                      className="rounded-lg border border-line bg-elevated px-3 py-1.5 text-xs font-medium text-fg hover:bg-hover disabled:opacity-50"
                    >
                      {t('kafka.queryLatest')}
                    </button>
                    <label className="flex items-center gap-1 text-xs text-fg-muted">
                      <input
                        type="checkbox"
                        checked={applyMasking}
                        onChange={(e) => setApplyMasking(e.target.checked)}
                      />
                      Masking
                    </label>
                    <button
                      type="button"
                      onClick={handleExportDump}
                      disabled={messages.length === 0}
                      title="Exportar dump JSONL"
                      className="flex items-center gap-1 rounded-lg border border-line bg-elevated px-2.5 py-1.5 text-xs text-fg hover:bg-hover disabled:opacity-40"
                    >
                      <Download className="h-3.5 w-3.5" /> {t('kafka.dump')}
                    </button>
                    <button
                      type="button"
                      onClick={() => setSoundAlert((s) => !s)}
                      title={t('kafka.soundAlert')}
                      className={`rounded-lg border p-1.5 ${
                        soundAlert ? 'border-brand bg-brand/15 text-brand' : 'border-line bg-elevated text-fg-muted'
                      }`}
                    >
                      <Volume2 className="h-3.5 w-3.5" />
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleToggleStream()}
                      disabled={!selectedTopic}
                      className={`flex items-center gap-1.5 rounded-lg px-3 py-1.5 text-xs font-semibold ${
                        streaming ? 'bg-danger text-white' : 'bg-ok/20 text-ok hover:bg-ok/30'
                      }`}
                    >
                      {streaming ? <Square className="h-3 w-3" /> : <Play className="h-3 w-3" />}
                      {streaming ? t('kafka.stopTail') : t('kafka.liveTail')}
                    </button>
                  </div>

                  <div className="min-h-0 flex-1 overflow-hidden">
                    <VirtualMessageTable
                      rows={messages}
                      getKey={(m) => m.id}
                      selectedKey={selectedMessage?.id}
                      onSelect={(m) => setSelectedMessage(m)}
                      emptyText={t('kafka.emptyMessages')}
                      heightClass="h-full"
                      columns={[
                      {
                        key: 'partition',
                        header: 'Part',
                        defaultWidth: 64,
                        render: (m) => <span className="text-info">p{m.partition}</span>,
                      },
                      {
                        key: 'offset',
                        header: 'Offset',
                        defaultWidth: 88,
                        render: (m) => m.offset,
                      },
                      {
                        key: 'key',
                        header: 'Key',
                        defaultWidth: 130,
                        render: (m) => (
                          <span className="text-fg-muted">
                            {m.key === null ? '<null>' : m.key || '""'}
                          </span>
                        ),
                      },
                      {
                        key: 'value',
                        header: 'Payload',
                        widthClass: 'min-w-[160px] flex-1',
                        render: (m) => (
                          <span className="text-fg">
                            {m.value === null ? '<null>' : m.value.replace(/\s+/g, ' ')}
                          </span>
                        ),
                      },
                      {
                        key: 'size',
                        header: 'Size',
                        defaultWidth: 72,
                        align: 'right',
                        render: (m) => <span className="text-fg-muted">{m.rawSizeBytes}B</span>,
                      },
                      {
                        key: 'ts',
                        header: 'Hora',
                        defaultWidth: 96,
                        align: 'right',
                        render: (m) => (
                          <span className="text-fg-muted">
                            {new Date(m.timestamp).toLocaleTimeString()}
                          </span>
                        ),
                      },
                    ]}
                  />
                  </div>

                  <SplitResizer
                    direction="horizontal"
                    currentSize={msgTableHeight}
                    onResize={setMsgTableHeight}
                    onReset={resetMsgTableHeight}
                  />

                  {selectedMessage && (
                    <div className="mt-2 max-h-60 shrink-0 overflow-y-auto rounded-lg border border-line bg-shell p-3">
                      <div className="mb-1 flex flex-wrap items-center justify-between gap-2 font-mono text-[11px] text-fg-muted">
                        <span>
                          p{selectedMessage.partition} • offset {selectedMessage.offset} • key:{' '}
                          {selectedMessage.key === null ? '<null>' : selectedMessage.key || '""'}
                        </span>
                        <button
                          type="button"
                          onClick={() => handleLoadIntoProducer(selectedMessage)}
                          className="rounded border border-line bg-elevated px-2 py-0.5 text-[11px] text-brand hover:bg-hover"
                        >
                          {t('common.editAndResend')}
                        </button>
                      </div>
                      <PayloadViewer value={selectedMessage.value} />
                    </div>
                  )}
                </div>

                <div ref={producerRef} className="shrink-0 bg-panel p-3">
                  <div className="mb-3 flex items-center justify-between">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">
                      {t('kafka.produceToTopic')} {selectedTopic ? `→ ${selectedTopic}` : ''}
                    </h3>
                    <div className="flex items-center gap-3 text-xs">
                      <label className="flex items-center gap-1.5 text-fg-muted">
                        <input
                          type="checkbox"
                          checked={prodTokens}
                          onChange={(e) => setProdTokens(e.target.checked)}
                        />
                        {t('kafka.dynamicTokens')}
                      </label>
                      <label className="flex items-center gap-1.5 text-fg-muted">
                        {t('kafka.batch')}:
                        <input
                          type="number"
                          min={1}
                          max={500000}
                          value={prodBatch}
                          onChange={(e) => setProdBatch(Number(e.target.value))}
                          className="w-20 rounded border border-line bg-shell px-2 py-0.5 font-mono text-fg"
                        />
                      </label>
                    </div>
                  </div>

                  <div className="space-y-2 text-xs">
                    <div className="flex flex-wrap items-center gap-2">
                      <input
                        type="number"
                        min={0}
                        value={prodPartition}
                        onChange={(e) => setProdPartition(e.target.value)}
                        placeholder={t('kafka.partitionAuto')}
                        className="w-28 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                      />
                      <input
                        type="text"
                        value={prodKey}
                        disabled={prodKeyNull}
                        onChange={(e) => setProdKey(e.target.value)}
                        placeholder={t('kafka.keyOptional')}
                        className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg disabled:opacity-40"
                      />
                      <label className="flex items-center gap-1.5 text-fg-muted">
                        <input
                          type="checkbox"
                          checked={prodKeyNull}
                          onChange={(e) => setProdKeyNull(e.target.checked)}
                        />
                        Key = null real
                      </label>
                      <button
                        type="button"
                        onClick={() => setProdHeaders((h) => [...h, { key: '', value: '' }])}
                        className="rounded border border-line bg-elevated px-2 py-1 text-[11px] text-fg hover:bg-hover"
                      >
                        + Header
                      </button>
                    </div>

                    {prodHeaders.length > 0 && (
                      <div className="space-y-1">
                        {prodHeaders.map((h, idx) => (
                          <div key={idx} className="flex items-center gap-2">
                            <input
                              type="text"
                              value={h.key}
                              onChange={(e) =>
                                setProdHeaders((prev) =>
                                  prev.map((item, i) => (i === idx ? { ...item, key: e.target.value } : item)),
                                )
                              }
                              placeholder="header key"
                              className="w-40 rounded border border-line bg-shell px-2 py-1 font-mono text-[11px] text-fg"
                            />
                            <input
                              type="text"
                              value={h.value}
                              onChange={(e) =>
                                setProdHeaders((prev) =>
                                  prev.map((item, i) => (i === idx ? { ...item, value: e.target.value } : item)),
                                )
                              }
                              placeholder="header value"
                              className="flex-1 rounded border border-line bg-shell px-2 py-1 font-mono text-[11px] text-fg"
                            />
                            <button
                              type="button"
                              onClick={() => setProdHeaders((prev) => prev.filter((_, i) => i !== idx))}
                              className="rounded p-1 text-fg-subtle hover:text-danger"
                            >
                              <Trash2 className="h-3 w-3" />
                            </button>
                          </div>
                        ))}
                      </div>
                    )}

                    <textarea
                      rows={3}
                      value={prodValue}
                      onChange={(e) => setProdValue(e.target.value)}
                      className="w-full rounded-lg border border-line bg-shell p-2.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
                    />

                    <div className="flex items-center justify-between">
                      <span className="text-[11px] text-ok">{prodFeedback}</span>
                      <button
                        type="button"
                        onClick={() => void handleProduce()}
                        disabled={!selectedTopic}
                        className="flex items-center gap-1.5 rounded-lg bg-brand px-4 py-1.5 text-xs font-semibold text-white shadow-brand hover:bg-brand-hover disabled:opacity-50"
                      >
                        <Send className="h-3.5 w-3.5" />
                        {t('kafka.send')}
                      </button>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          )}

          {kafkaTab === 'consumers' && (
            <div className="flex h-full flex-1 flex-col overflow-hidden bg-panel xl:flex-row">
              <div
                style={{ width: `${consumersLeftWidth}px` }}
                className="flex min-h-0 w-full shrink-0 flex-col overflow-hidden p-3 xl:h-full xl:w-auto"
              >
                <div className="mb-3 flex shrink-0 items-center justify-between">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">Consumer Groups</h3>
                  <button
                    type="button"
                    onClick={() => void loadConsumers()}
                    className="rounded p-1 text-fg-muted hover:bg-hover hover:text-fg"
                  >
                    <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
                  </button>
                </div>
                <div className="min-h-0 flex-1 space-y-1.5 overflow-y-auto">
                  {consumers.map((g) => (
                    <div
                      key={g.groupId}
                      onClick={() => void handleSelectGroup(g.groupId)}
                      className={`cursor-pointer rounded-lg border p-2.5 text-xs ${
                        selectedGroup === g.groupId
                          ? 'border-brand/50 bg-elevated'
                          : 'border-line bg-shell hover:bg-hover'
                      }`}
                    >
                      <div className="flex items-center justify-between">
                        <span className="font-mono font-semibold text-fg">{g.groupId}</span>
                        <div className="flex items-center gap-1.5">
                          <span className="rounded bg-elevated px-2 py-0.5 font-mono text-[10px] text-warn">
                            Lag: {g.totalLag}
                          </span>
                          <button
                            type="button"
                            title="Excluir Consumer Group"
                            onClick={(e) => {
                              e.stopPropagation();
                              void handleDeleteGroup(g.groupId);
                            }}
                            className="rounded p-0.5 text-fg-subtle hover:text-danger"
                          >
                            <Trash2 className="h-3.5 w-3.5" />
                          </button>
                        </div>
                      </div>
                      <div className="mt-1 text-[11px] text-fg-muted">
                        {g.state} • {g.memberCount} membro(s)
                      </div>
                    </div>
                  ))}
                </div>
              </div>

              <div className="hidden xl:flex">
                <SplitResizer
                  direction="vertical"
                  currentSize={consumersLeftWidth}
                  onResize={setConsumersLeftWidth}
                  onReset={resetConsumersLeftWidth}
                />
              </div>

              <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden p-3">
                <div className="mb-3 flex shrink-0 items-center justify-between">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">
                    Offsets {selectedGroup ? `— ${selectedGroup}` : ''}
                  </h3>
                  {selectedGroup && (
                    <div className="flex flex-wrap items-center gap-1.5">
                      <button
                        type="button"
                        onClick={() => void handleResetOffsets('earliest')}
                        className="flex items-center gap-1 rounded border border-line bg-elevated px-2 py-1 text-[11px] text-fg hover:bg-hover"
                      >
                        <RotateCcw className="h-3 w-3" /> Earliest
                      </button>
                      <button
                        type="button"
                        onClick={() => void handleResetOffsets('latest')}
                        className="flex items-center gap-1 rounded border border-line bg-elevated px-2 py-1 text-[11px] text-fg hover:bg-hover"
                      >
                        <RotateCcw className="h-3 w-3" /> Latest
                      </button>
                      <input
                        type="text"
                        value={customResetOffset}
                        onChange={(e) => setCustomResetOffset(e.target.value)}
                        placeholder="offset"
                        className="w-16 rounded border border-line bg-shell px-2 py-0.5 font-mono text-[11px] text-fg"
                      />
                      <button
                        type="button"
                        onClick={() => void handleResetOffsets('offset')}
                        className="rounded bg-brand px-2 py-1 text-[11px] font-medium text-white hover:bg-brand-hover"
                      >
                        Set
                      </button>
                    </div>
                  )}
                </div>
                <div className="min-h-0 flex-1 overflow-hidden">
                  <VirtualMessageTable
                    rows={groupOffsets}
                    getKey={(r) => `${r.topic}-${r.partition}`}
                    heightClass="h-full"
                    emptyText="Selecione um Consumer Group para inspecionar os offsets."
                    columns={[
                      {
                        key: 'topic',
                        header: 'Tópico',
                        defaultWidth: 200,
                        render: (r) => <span className="text-fg">{r.topic}</span>,
                      },
                      {
                        key: 'partition',
                        header: 'Part',
                        defaultWidth: 70,
                        render: (r) => r.partition,
                      },
                      {
                        key: 'current',
                        header: 'Current',
                        defaultWidth: 110,
                        align: 'right',
                        render: (r) => r.currentOffset,
                      },
                      {
                        key: 'leo',
                        header: 'LEO',
                        defaultWidth: 110,
                        align: 'right',
                        render: (r) => r.logEndOffset,
                      },
                      {
                        key: 'lag',
                        header: 'Lag',
                        widthClass: 'min-w-[90px] flex-1',
                        align: 'right',
                        render: (r) => <span className="text-warn">{r.lag}</span>,
                      },
                    ]}
                  />
                </div>
              </div>
            </div>
          )}

          {kafkaTab === 'acls' && (
            <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
              <div className="flex flex-wrap items-center gap-2 border-b border-line p-3 text-xs">
                <input
                  type="text"
                  value={aclPrincipal}
                  onChange={(e) => setAclPrincipal(e.target.value)}
                  placeholder="User:app"
                  className="rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                />
                <input
                  type="text"
                  value={aclResource}
                  onChange={(e) => setAclResource(e.target.value)}
                  placeholder="Nome do tópico ou *"
                  className="rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                />
                <select
                  value={aclOp}
                  onChange={(e) => setAclOp(e.target.value as KafkaAclEntry['operation'])}
                  className="rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                >
                  <option value="READ">READ (Consumer)</option>
                  <option value="WRITE">WRITE (Producer)</option>
                  <option value="ALL">ALL</option>
                </select>
                <button
                  type="button"
                  onClick={() => void handleCreateAcl()}
                  className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                >
                  + Criar ACL
                </button>
              </div>

              <div className="flex-1 bg-panel p-3">
                <table className="w-full text-left font-mono text-xs">
                  <thead className="border-b border-line text-fg-muted">
                    <tr>
                      <th className="py-2">Principal</th>
                      <th className="py-2">Recurso</th>
                      <th className="py-2">Operação</th>
                      <th className="py-2">Permissão</th>
                      <th className="py-2">Host</th>
                      <th className="py-2 text-right">Ações</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-line">
                    {acls.map((a, idx) => (
                      <tr key={`${a.principal}-${a.resourceName}-${idx}`}>
                        <td className="py-2">{a.principal}</td>
                        <td className="py-2">
                          {a.resourceType}:{a.resourceName}
                        </td>
                        <td className="py-2 text-brand">{a.operation}</td>
                        <td className="py-2 text-ok">{a.permissionType}</td>
                        <td className="py-2">{a.host}</td>
                        <td className="py-2 text-right">
                          <button
                            type="button"
                            onClick={() => void handleDeleteAcl(a)}
                            className="rounded p-1 text-fg-subtle hover:text-danger"
                          >
                            <Trash2 className="h-3.5 w-3.5" />
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {kafkaTab === 'schemas' && (
            <SchemaRegistryTab brokerId={broker.id} onError={setError} />
          )}

          {kafkaTab === 'connect' && (
            <KafkaConnectTab brokerId={broker.id} onError={setError} />
          )}

          {kafkaTab === 'utilities' && (
            <div className="flex h-full flex-1 flex-col overflow-hidden bg-panel xl:flex-row">
              <div
                style={{ width: `${utilitiesLeftWidth}px` }}
                className="min-h-0 w-full shrink-0 overflow-y-auto p-3 xl:h-full xl:w-auto"
              >
                <h3 className="mb-3 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  <Activity className="h-3.5 w-3.5 text-brand" /> {t('kafka.networkDiagTitle')}
                </h3>
                <div className="flex flex-wrap gap-2 text-xs">
                  <input
                    type="text"
                    value={diagHost}
                    onChange={(e) => setDiagHost(e.target.value)}
                    className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                  />
                  <input
                    type="number"
                    value={diagPort}
                    onChange={(e) => setDiagPort(Number(e.target.value))}
                    className="w-24 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                  />
                  <label className="flex items-center gap-1.5 text-fg-muted">
                    <input type="checkbox" checked={diagTls} onChange={(e) => setDiagTls(e.target.checked)} />
                    TLS
                  </label>
                  <button
                    type="button"
                    onClick={() => void handleDiagnose()}
                    className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                  >
                    Testar
                  </button>
                </div>
                {diagResult && (
                  <div className="mt-3">
                    <PayloadViewer value={JSON.stringify(diagResult, null, 2)} />
                  </div>
                )}

                {/* Regras de Data Masking */}
                <div className="mt-5 border-t border-line pt-4">
                  <h4 className="mb-2 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                    Data Masking (JSON Paths)
                  </h4>
                  <div className="flex gap-2 text-xs">
                    <input
                      type="text"
                      value={newMaskPath}
                      onChange={(e) => setNewMaskPath(e.target.value)}
                      placeholder="$.cpf ou $.user.password"
                      className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                    />
                    <button
                      type="button"
                      onClick={() => void handleAddMaskRule()}
                      className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                    >
                      + Regra
                    </button>
                  </div>
                  <div className="mt-2 space-y-1">
                    {maskingRules.map((r) => (
                      <div
                        key={r.id}
                        className="flex items-center justify-between rounded border border-line bg-shell px-2.5 py-1 font-mono text-[11px]"
                      >
                        <span>{r.fieldPaths.join(', ')} ({r.strategy})</span>
                        <button
                          type="button"
                          onClick={() => void handleRemoveMaskRule(r.id)}
                          className="text-fg-subtle hover:text-danger"
                        >
                          <Trash2 className="h-3 w-3" />
                        </button>
                      </div>
                    ))}
                  </div>
                </div>

                {/* Preferências Globais */}
                <div className="mt-5 border-t border-line pt-4">
                  <h4 className="mb-2 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                    {t('kafka.globalPrefsTitle')}
                  </h4>
                  <div className="flex flex-wrap items-center gap-2 text-xs">
                    <input
                      type="number"
                      value={globalTimeoutMs}
                      onChange={(e) => setGlobalTimeoutMs(Number(e.target.value))}
                      className="w-28 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                      title="Timeout Global (ms)"
                    />
                    <input
                      type="text"
                      value={proxyUrl}
                      onChange={(e) => setProxyUrl(e.target.value)}
                      placeholder="Proxy URL (opcional)"
                      className="flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                    />
                    <button
                      type="button"
                      onClick={() => void handleSaveGlobalPrefs()}
                      className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                    >
                      Salvar
                    </button>
                    <button
                      type="button"
                      onClick={() => void handleResetPrefs()}
                      className="rounded-lg border border-line bg-elevated px-2.5 py-1.5 text-fg hover:bg-hover"
                    >
                      Reset
                    </button>
                  </div>
                </div>
              </div>

              <div className="hidden xl:flex">
                <SplitResizer
                  direction="vertical"
                  currentSize={utilitiesLeftWidth}
                  onResize={setUtilitiesLeftWidth}
                  onReset={resetUtilitiesLeftWidth}
                />
              </div>

              <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden p-3">
                <h3 className="mb-3 shrink-0 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  Health &amp; Event Log Local
                </h3>
                <div className="min-h-0 flex-1 overflow-hidden">
                  <VirtualMessageTable
                    rows={logs}
                    getKey={(l) => l.id}
                    heightClass="h-full"
                    emptyText="Nenhum evento registrado."
                    columns={[
                      {
                        key: 'time',
                        header: 'Hora',
                        defaultWidth: 88,
                        render: (l) => <span className="text-fg-muted">{l.timestamp.slice(11, 19)}</span>,
                      },
                      {
                        key: 'level',
                        header: 'Nível',
                        defaultWidth: 72,
                        render: (l) => (
                          <span className={l.level === 'error' ? 'text-danger' : 'text-ok'}>
                            {l.level.toUpperCase()}
                          </span>
                        ),
                      },
                      {
                        key: 'message',
                        header: 'Mensagem',
                        widthClass: 'min-w-[200px] flex-1',
                        render: (l) => l.message,
                      },
                    ]}
                  />
                </div>
              </div>
            </div>
          )}

          {kafkaTab === 'ksqldb' && (
            <KsqlDbTab brokerId={broker.id} onError={setError} />
          )}
            </>
          )}
        </div>
      </div>
    </div>
  );
}
