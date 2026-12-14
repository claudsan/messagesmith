import { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Inbox,
  RefreshCw,
  Eye,
  GitBranch,
  Activity,
  Play,
  Square,
  ShieldAlert,
  Send,
  Plus,
  Trash2,
  Eraser,
  Download,
  Wrench,
} from 'lucide-react';
import { useAppStore, type RabbitTab } from '@/store/useAppStore';
import { PayloadViewer } from '@/components/common/PayloadViewer';
import { VirtualMessageTable } from '@/components/common/VirtualMessageTable';
import { SplitResizer, useResizablePane } from '@/components/common/SplitResizer';
import { UtilitiesPanel } from '@/components/common/UtilitiesPanel';
import { TopologyGraphSvg } from '@/components/rabbitmq/TopologyGraphSvg';
import type {
  BrokerProfile,
  RabbitDlqGroup,
  RabbitDrainForecast,
  RabbitHealthFinding,
  RabbitMessageRecord,
  RabbitQueueSummary,
  RabbitReplayResult,
  RabbitTopologyGraph,
} from '@shared/types';

const RABBIT_TABS: Array<{ id: RabbitTab; label: string; icon: typeof Inbox }> = [
  { id: 'queues', label: 'Filas & Streams (Safe Peek)', icon: Inbox },
  { id: 'dlq', label: 'Busca & DLQ Replay', icon: RefreshCw },
  { id: 'livespy', label: 'Live Spy', icon: Eye },
  { id: 'topology', label: 'Topologia & Bindings', icon: GitBranch },
  { id: 'health', label: 'Health & Drain Forecast', icon: Activity },
  { id: 'utilities', label: 'Rede & Utilitários', icon: Wrench },
];

export function RabbitWorkspace({ broker }: { broker: BrokerProfile }) {
  const { t } = useTranslation();
  const { rabbitTab, setRabbitTab, statuses, connectBroker } = useAppStore();
  const status = statuses[broker.id] ?? 'disconnected';
  const defaultVhost = broker.config.kind === 'rabbitmq' ? broker.config.vhost : '/';

  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [queues, setQueues] = useState<RabbitQueueSummary[]>([]);
  const [selectedQueue, setSelectedQueue] = useState('');
  const [newQueueName, setNewQueueName] = useState('');
  const [newQueueType, setNewQueueType] = useState<'classic' | 'quorum' | 'stream'>('classic');
  const [peekMessages, setPeekMessages] = useState<RabbitMessageRecord[]>([]);
  const [selectedPeek, setSelectedPeek] = useState<RabbitMessageRecord | null>(null);
  const { size: queuesWidth, updateSize: setQueuesWidth, resetSize: resetQueuesWidth } = useResizablePane(
    'messagesmith-rabbit-queues-w',
    300,
    220,
    480,
  );
  const { size: peekTableHeight, updateSize: setPeekTableHeight, resetSize: resetPeekTableHeight } = useResizablePane(
    'messagesmith-rabbit-table-h',
    260,
    140,
    520,
  );
  const { size: healthLeftWidth, updateSize: setHealthLeftWidth, resetSize: resetHealthLeftWidth } = useResizablePane(
    'messagesmith-rabbit-health-w',
    480,
    260,
    900,
  );
  const [filterText, setFilterText] = useState('');
  const [filterRegex, setFilterRegex] = useState('');
  const [filterHeader, setFilterHeader] = useState('');
  const [pubExchange, setPubExchange] = useState('');
  const [pubRoutingKey, setPubRoutingKey] = useState('');
  const [pubPayload, setPubPayload] = useState('{"event":"test","ts":"now"}');
  const [pubFeedback, setPubFeedback] = useState<string | null>(null);
  const filterInputRef = useRef<HTMLInputElement>(null);
  const producerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k' && rabbitTab === 'queues') {
        e.preventDefault();
        filterInputRef.current?.focus();
        filterInputRef.current?.select();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [rabbitTab]);

  const handleLoadIntoProducer = (m: RabbitMessageRecord) => {
    setPubExchange(m.exchange);
    setPubRoutingKey(m.routingKey);
    setPubPayload(m.payload);
    producerRef.current?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  };

  const handleExportDump = () => {
    if (peekMessages.length === 0) return;
    const jsonl = peekMessages.map((m) => JSON.stringify(m)).join('\n');
    const blob = new Blob([jsonl], { type: 'application/x-ndjson' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `${selectedQueue || 'queue'}-peek.jsonl`;
    a.click();
    URL.revokeObjectURL(url);
  };

  // Live Spy
  const [spyActive, setSpyActive] = useState(false);
  const [spyFilter, setSpyFilter] = useState('');
  const [spyMessages, setSpyMessages] = useState<RabbitMessageRecord[]>([]);
  const [selectedSpy, setSelectedSpy] = useState<RabbitMessageRecord | null>(null);

  // DLQ & Replay
  const [dlqGroups, setDlqGroups] = useState<RabbitDlqGroup[]>([]);
  const [targetExchange, setTargetExchange] = useState('');
  const [targetRoutingKey, setTargetRoutingKey] = useState('');
  const [throttleRate, setThrottleRate] = useState(20);
  const [dryRun, setDryRun] = useState(true);
  const [stripDeath, setStripDeath] = useState(true);
  const [replayResult, setReplayResult] = useState<RabbitReplayResult | null>(null);

  // Topologia & Health
  const [topology, setTopology] = useState<RabbitTopologyGraph | null>(null);
  const [newExName, setNewExName] = useState('');
  const [newExType, setNewExType] = useState<'direct' | 'fanout' | 'topic' | 'headers'>('topic');
  const [bindSource, setBindSource] = useState('');
  const [bindDest, setBindDest] = useState('');
  const [bindRk, setBindRk] = useState('');
  const [findings, setFindings] = useState<RabbitHealthFinding[]>([]);
  const [forecasts, setForecasts] = useState<RabbitDrainForecast[]>([]);

  const loadQueues = async () => {
    if (!window.messagesmith) return;
    setLoading(true);
    setError(null);
    const res = await window.messagesmith.rabbitmq.listQueues(broker.id, defaultVhost);
    if (res.ok && res.data) {
      setQueues(res.data);
      if (!selectedQueue && res.data.length > 0) setSelectedQueue(res.data[0].name);
    } else {
      setError(res.error ?? 'Falha ao listar filas');
    }
    setLoading(false);
  };

  const handleCreateQueue = async () => {
    if (!newQueueName.trim() || !window.messagesmith) return;
    setError(null);
    const res = await window.messagesmith.rabbitmq.createQueue(broker.id, {
      vhost: defaultVhost,
      name: newQueueName.trim(),
      type: newQueueType,
      durable: true,
    });
    if (res.ok) {
      setNewQueueName('');
      void loadQueues();
    } else {
      setError(res.error ?? 'Falha ao criar fila');
    }
  };

  const handleDeleteQueue = async (queue: string) => {
    if (!window.messagesmith) return;
    setError(null);
    const res = await window.messagesmith.rabbitmq.deleteQueue(broker.id, defaultVhost, queue);
    if (res.ok) {
      if (selectedQueue === queue) {
        setSelectedQueue('');
        setPeekMessages([]);
      }
      void loadQueues();
    } else {
      setError(res.error ?? 'Falha ao excluir fila');
    }
  };

  const handlePurgeQueue = async (queue: string) => {
    if (!window.messagesmith) return;
    setError(null);
    const res = await window.messagesmith.rabbitmq.purgeQueue(broker.id, defaultVhost, queue);
    if (res.ok) {
      if (selectedQueue === queue) setPeekMessages([]);
      void loadQueues();
    } else {
      setError(res.error ?? 'Falha ao esvaziar fila');
    }
  };

  const handlePublishMessage = async () => {
    const rk = pubRoutingKey.trim() || selectedQueue;
    if (!rk || !window.messagesmith) return;
    setError(null);
    setPubFeedback(null);
    const res = await window.messagesmith.rabbitmq.publishMessage(broker.id, {
      vhost: defaultVhost,
      exchange: pubExchange.trim(),
      routingKey: rk,
      payload: pubPayload,
      contentType: 'application/json',
    });
    if (res.ok) {
      setPubFeedback(`Mensagem publicada em "${pubExchange.trim() || '(default)'}" → "${rk}".`);
      void loadQueues();
    } else {
      setError(res.error ?? 'Falha ao publicar mensagem');
    }
  };

  const handleSafePeek = async () => {
    if (!selectedQueue || !window.messagesmith) return;
    setLoading(true);
    setError(null);
    const hasFilter = filterText || filterRegex || filterHeader;
    const res = await window.messagesmith.rabbitmq.safePeek(broker.id, {
      vhost: defaultVhost,
      queue: selectedQueue,
      count: 50,
      requeueMode: 'ack_requeue_true',
      filter: hasFilter
        ? {
            text: filterText || undefined,
            regex: filterRegex || undefined,
            headerKey: filterHeader || undefined,
          }
        : undefined,
    });
    if (res.ok && res.data) setPeekMessages(res.data);
    else setError(res.error ?? 'Falha no Safe Peek');
    setLoading(false);
  };

  const handleToggleLiveSpy = async () => {
    if (!selectedQueue || !window.messagesmith) return;
    const streamId = `rabbit-spy-${broker.id}`;
    if (spyActive) {
      await window.messagesmith.streams.stop(streamId);
      setSpyActive(false);
    } else {
      const res = await window.messagesmith.streams.start({
        streamId,
        brokerId: broker.id,
        kind: 'rabbitmq',
        target: selectedQueue,
        filterText: spyFilter || undefined,
      });
      if (res.ok) setSpyActive(true);
      else setError(res.error ?? 'Falha ao iniciar Live Spy');
    }
  };

  const handleLoadDlqGroups = async () => {
    if (!selectedQueue || !window.messagesmith) return;
    setLoading(true);
    setError(null);
    const res = await window.messagesmith.rabbitmq.getDlqGroups(broker.id, defaultVhost, selectedQueue);
    if (res.ok && res.data) setDlqGroups(res.data);
    else setError(res.error ?? 'Falha ao agrupar DLQ');
    setLoading(false);
  };

  const handleReplayGroup = async (messageIds: string[]) => {
    if (!selectedQueue || !window.messagesmith) return;
    setLoading(true);
    setReplayResult(null);
    const res = await window.messagesmith.rabbitmq.replayMessages(broker.id, {
      sourceVhost: defaultVhost,
      sourceQueue: selectedQueue,
      targetExchange,
      targetRoutingKey,
      messageIds,
      throttleRatePerSec: throttleRate,
      dryRun,
      stripDeathHeaders: stripDeath,
    });
    if (res.ok && res.data) setReplayResult(res.data);
    else setError(res.error ?? 'Falha no Replay');
    setLoading(false);
  };

  useEffect(() => {
    const unsub = window.messagesmith?.streams.onBatch((batch) => {
      if (batch.brokerId === broker.id && batch.kind === 'rabbitmq') {
        setSpyMessages((prev) => [...(batch.records as RabbitMessageRecord[]), ...prev].slice(0, 300));
      }
    });
    return () => unsub?.();
  }, [broker.id]);

  const loadTopology = async () => {
    const r = await window.messagesmith?.rabbitmq.getTopology(broker.id, defaultVhost);
    if (r?.ok && r.data) setTopology(r.data);
    else if (r && !r.ok) setError(r.error ?? 'Erro ao carregar topologia');
  };

  const handleCreateExchange = async () => {
    if (!newExName.trim() || !window.messagesmith) return;
    const res = await window.messagesmith.rabbitmq.createExchange(broker.id, {
      vhost: defaultVhost,
      name: newExName.trim(),
      type: newExType,
      durable: true,
    });
    if (res.ok) {
      setNewExName('');
      void loadTopology();
    } else {
      setError(res.error ?? 'Erro ao criar exchange');
    }
  };

  const handleCreateBinding = async () => {
    if (!bindSource.trim() || !bindDest.trim() || !window.messagesmith) return;
    const res = await window.messagesmith.rabbitmq.createBinding(broker.id, {
      vhost: defaultVhost,
      source: bindSource.trim(),
      destination: bindDest.trim(),
      routingKey: bindRk.trim(),
    });
    if (res.ok) {
      setBindRk('');
      void loadTopology();
    } else {
      setError(res.error ?? 'Erro ao criar binding');
    }
  };

  useEffect(() => {
    setError(null);
    if (status !== 'connected') {
      setQueues([]);
      setPeekMessages([]);
      setDlqGroups([]);
      setTopology(null);
      setFindings([]);
      setForecasts([]);
      return;
    }
    if (rabbitTab === 'queues' || rabbitTab === 'dlq' || rabbitTab === 'livespy') {
      void loadQueues();
    } else if (rabbitTab === 'topology') {
      void loadTopology();
    } else if (rabbitTab === 'health') {
      void Promise.all([
        window.messagesmith?.rabbitmq.getHealthReport(broker.id, defaultVhost),
        window.messagesmith?.rabbitmq.getDrainForecast(broker.id, defaultVhost),
      ]).then(([h, f]) => {
        if (h?.ok && h.data) setFindings(h.data);
        if (f?.ok && f.data) setForecasts(f.data);
      });
    }
  }, [broker.id, rabbitTab, status]);

  return (
    <div className="flex flex-1 flex-col overflow-hidden bg-shell">
      <nav className="flex items-center gap-1 overflow-x-auto border-b border-line bg-panel/70 px-4 py-2">
        {RABBIT_TABS.map((tab) => {
          const Icon = tab.icon;
          const active = rabbitTab === tab.id;
          return (
            <button
              key={tab.id}
              type="button"
              onClick={() => setRabbitTab(tab.id)}
              className={`flex shrink-0 items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-medium transition-colors ${
                active
                  ? 'bg-elevated text-brand ring-1 ring-brand/40'
                  : 'text-fg-muted hover:bg-hover hover:text-fg'
              }`}
            >
              <Icon className="h-3.5 w-3.5" />
              {t(`rabbitmq.tabs.${tab.id}`)}
            </button>
          );
        })}
      </nav>

      <div className="flex-1 overflow-hidden">
        <div className="flex h-full w-full flex-col">
          {status !== 'connected' && rabbitTab !== 'utilities' ? (
            <div className="flex h-full flex-col items-center justify-center bg-panel p-10 text-center">
              <h2 className="text-sm font-semibold text-fg">{broker.name}</h2>
              <p className="mt-1 font-mono text-xs text-fg-muted">
                Status: {status.toUpperCase()} — {t('rabbitmq.connectPrompt')}
              </p>
              <button
                type="button"
                disabled={status === 'connecting'}
                onClick={() => void connectBroker(broker.id)}
                className="mt-4 rounded-lg bg-brand px-4 py-2 text-xs font-semibold text-white shadow-brand hover:bg-brand-hover disabled:opacity-50"
              >
                {status === 'connecting' ? t('sidebar.connecting') : t('rabbitmq.connectButton')}
              </button>
            </div>
          ) : (
            <>
          {error && (
            <div className="rounded-lg border border-danger/40 bg-danger/10 px-4 py-2.5 text-xs text-danger">
              {error}
            </div>
          )}

          {rabbitTab === 'queues' && (
            <div className="flex h-full flex-1 flex-col overflow-hidden xl:flex-row">
              <div
                style={{ width: `${queuesWidth}px` }}
                className="flex w-full shrink-0 flex-col overflow-hidden bg-panel p-3 xl:h-full xl:w-auto"
              >
                <div className="mb-3 flex items-center justify-between">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">
                    {t('rabbitmq.queues')} ({defaultVhost})
                  </h3>
                  <button
                    type="button"
                    onClick={() => void loadQueues()}
                    className="rounded p-1 text-fg-muted hover:bg-hover hover:text-fg"
                  >
                    <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
                  </button>
                </div>

                <div className="mb-3 flex flex-wrap gap-1.5">
                  <input
                    type="text"
                    value={newQueueName}
                    onChange={(e) => setNewQueueName(e.target.value)}
                    placeholder="nova-fila"
                    className="min-w-[110px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
                  />
                  <select
                    value={newQueueType}
                    onChange={(e) => setNewQueueType(e.target.value as 'classic' | 'quorum' | 'stream')}
                    className="shrink-0 rounded-lg border border-line bg-shell px-2 py-1.5 font-mono text-[11px] text-fg"
                  >
                    <option value="classic">classic</option>
                    <option value="quorum">quorum</option>
                    <option value="stream">stream</option>
                  </select>
                  <button
                    type="button"
                    onClick={() => void handleCreateQueue()}
                    title="Criar fila"
                    className="flex shrink-0 items-center rounded-lg bg-brand px-2.5 py-1.5 text-xs font-medium text-white hover:bg-brand-hover"
                  >
                    <Plus className="h-3.5 w-3.5" />
                  </button>
                </div>

                <div className="min-h-0 flex-1 space-y-1 overflow-y-auto">
                  {queues.map((q) => (
                    <div
                      key={q.name}
                      onClick={() => setSelectedQueue(q.name)}
                      className={`group flex cursor-pointer items-center justify-between gap-2 rounded-lg px-2.5 py-2 text-xs ${
                        selectedQueue === q.name
                          ? 'bg-elevated text-brand ring-1 ring-brand/40'
                          : 'text-fg hover:bg-hover'
                      }`}
                    >
                      <div className="min-w-0">
                        <div className="truncate font-mono font-medium">{q.name}</div>
                        <div className="mt-0.5 text-[10px] text-fg-muted">
                          Ready: {q.messagesReady} • Unacked: {q.messagesUnacked} • Cons: {q.consumers}
                        </div>
                      </div>
                      <div className="flex shrink-0 items-center gap-0.5 opacity-0 group-hover:opacity-100">
                        <button
                          type="button"
                          title="Esvaziar fila (Purge)"
                          onClick={(e) => {
                            e.stopPropagation();
                            void handlePurgeQueue(q.name);
                          }}
                          className="rounded p-1 text-fg-subtle hover:text-warn"
                        >
                          <Eraser className="h-3.5 w-3.5" />
                        </button>
                        <button
                          type="button"
                          title="Excluir fila"
                          onClick={(e) => {
                            e.stopPropagation();
                            void handleDeleteQueue(q.name);
                          }}
                          className="rounded p-1 text-fg-subtle hover:text-danger"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    </div>
                  ))}
                </div>
              </div>

              <div className="hidden xl:flex">
                <SplitResizer
                  direction="vertical"
                  currentSize={queuesWidth}
                  onResize={setQueuesWidth}
                  onReset={resetQueuesWidth}
                />
              </div>

              <div className="flex min-w-0 flex-1 flex-col overflow-hidden bg-shell">
                <div className="flex min-h-0 flex-1 flex-col overflow-hidden border-b border-line bg-panel p-3">
                  <div className="mb-3 flex shrink-0 flex-wrap items-center gap-2">
                  <input
                    ref={filterInputRef}
                    type="text"
                    value={filterText}
                    onChange={(e) => setFilterText(e.target.value)}
                    placeholder={t('rabbitmq.filterPlaceholder')}
                    className="min-w-[140px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 text-xs text-fg focus:border-brand focus:outline-none"
                  />
                  <input
                    type="text"
                    value={filterRegex}
                    onChange={(e) => setFilterRegex(e.target.value)}
                    placeholder="Regex (ex.: order_\\d+)"
                    className="w-36 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
                  />
                  <input
                    type="text"
                    value={filterHeader}
                    onChange={(e) => setFilterHeader(e.target.value)}
                    placeholder="Header key"
                    className="w-28 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
                  />
                  <button
                    type="button"
                    onClick={handleExportDump}
                    disabled={peekMessages.length === 0}
                    title={t('common.exportJsonl')}
                    className="flex items-center gap-1 rounded-lg border border-line bg-elevated px-2.5 py-1.5 text-xs text-fg hover:bg-hover disabled:opacity-40"
                  >
                    <Download className="h-3.5 w-3.5" /> {t('kafka.dump')}
                  </button>
                  <button
                    type="button"
                    onClick={() => void handleSafePeek()}
                    disabled={!selectedQueue || loading}
                    className="flex items-center gap-1.5 rounded-lg bg-brand px-3 py-1.5 text-xs font-semibold text-white hover:bg-brand-hover disabled:opacity-50"
                  >
                    <Play className="h-3 w-3" /> {t('rabbitmq.safePeek')}
                  </button>
                </div>

                  <div className="min-h-0 flex-1 overflow-hidden">
                    <VirtualMessageTable
                      rows={peekMessages}
                      getKey={(m) => m.id}
                      selectedKey={selectedPeek?.id}
                      onSelect={(m) => setSelectedPeek(m)}
                      heightClass="h-full"
                      emptyText='Selecione uma fila e clique em "Safe Peek" para inspecionar sem perder mensagens.'
                      columns={[
                        {
                          key: 'exchange',
                          header: 'Exchange',
                          defaultWidth: 140,
                          render: (m) => <span className="text-brand">{m.exchange || '(default)'}</span>,
                        },
                        {
                          key: 'rk',
                          header: 'Routing Key',
                          defaultWidth: 150,
                          render: (m) => <span className="text-fg-muted">{m.routingKey}</span>,
                        },
                        {
                          key: 'payload',
                          header: 'Payload',
                          widthClass: 'min-w-[160px] flex-1',
                          render: (m) => m.payload.replace(/\s+/g, ' '),
                        },
                        {
                          key: 'size',
                          header: 'Size',
                          defaultWidth: 72,
                          align: 'right',
                          render: (m) => <span className="text-fg-muted">{m.sizeBytes}B</span>,
                        },
                      ]}
                    />
                  </div>

                  <SplitResizer
                    direction="horizontal"
                    currentSize={peekTableHeight}
                    onResize={setPeekTableHeight}
                    onReset={resetPeekTableHeight}
                  />

                  {selectedPeek && (
                    <div className="mt-2 max-h-60 shrink-0 overflow-y-auto rounded-lg border border-line bg-shell p-3">
                      <div className="mb-1 flex items-center justify-between font-mono text-[11px] text-fg-muted">
                        <span>
                          exchange: {selectedPeek.exchange || '(default)'} • rk: {selectedPeek.routingKey} • {selectedPeek.sizeBytes} bytes
                        </span>
                        <button
                          type="button"
                          onClick={() => handleLoadIntoProducer(selectedPeek)}
                          className="rounded border border-line bg-elevated px-2 py-0.5 text-[11px] text-brand hover:bg-hover"
                        >
                          {t('common.editAndResend')}
                        </button>
                      </div>
                      <PayloadViewer value={selectedPeek.payload} />
                      {selectedPeek.deaths && selectedPeek.deaths.length > 0 && (
                        <div className="mt-2 rounded bg-danger/10 px-2 py-1 text-[10px] text-danger">
                          x-death:{' '}
                          {selectedPeek.deaths
                            .map((d) => `${d.reason} (${d.count}x em ${d.queue})`)
                            .join(' | ')}
                        </div>
                      )}
                    </div>
                  )}
                </div>

                {/* Publicar Mensagem */}
                <div ref={producerRef} className="shrink-0 bg-panel p-3 text-xs">
                  <h3 className="mb-2.5 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                    {t('rabbitmq.sendMessage')} {selectedQueue && !pubExchange.trim() ? `→ ${selectedQueue}` : ''}
                  </h3>
                  <div className="mb-2 flex flex-wrap gap-2">
                    <input
                      type="text"
                      value={pubExchange}
                      onChange={(e) => setPubExchange(e.target.value)}
                      placeholder={t('rabbitmq.exchangePlaceholder')}
                      className="min-w-[160px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                    />
                    <input
                      type="text"
                      value={pubRoutingKey}
                      onChange={(e) => setPubRoutingKey(e.target.value)}
                      placeholder={
                        selectedQueue
                          ? t('rabbitmq.routingKeyPlaceholder', { queue: selectedQueue })
                          : t('rabbitmq.routingKeyFallback')
                      }
                      className="min-w-[160px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                    />
                  </div>
                  <textarea
                    rows={3}
                    value={pubPayload}
                    onChange={(e) => setPubPayload(e.target.value)}
                    className="w-full rounded-lg border border-line bg-shell p-2.5 font-mono text-xs text-fg focus:border-brand focus:outline-none"
                  />
                  <div className="mt-2 flex items-center justify-between">
                    <span className="text-[11px] text-ok">{pubFeedback}</span>
                    <button
                      type="button"
                      onClick={() => void handlePublishMessage()}
                      disabled={!pubRoutingKey.trim() && !selectedQueue}
                      className="flex items-center gap-1.5 rounded-lg bg-brand px-4 py-1.5 font-semibold text-white hover:bg-brand-hover disabled:opacity-50"
                    >
                      <Send className="h-3.5 w-3.5" /> {t('rabbitmq.publishButton')}
                    </button>
                  </div>
                </div>
              </div>
            </div>
          )}

          {rabbitTab === 'dlq' && (
            <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
              <div className="flex flex-wrap items-center gap-3 border-b border-line p-3 text-xs">
                <select
                  value={selectedQueue}
                  onChange={(e) => setSelectedQueue(e.target.value)}
                  className="rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                >
                  {queues.map((q) => (
                    <option key={q.name} value={q.name}>
                      {q.name} ({q.messagesTotal})
                    </option>
                  ))}
                </select>
                <button
                  type="button"
                  onClick={() => void handleLoadDlqGroups()}
                  className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                >
                  {t('rabbitmq.groupDlq')}
                </button>
                <input
                  type="text"
                  value={targetExchange}
                  onChange={(e) => setTargetExchange(e.target.value)}
                  placeholder="Target Exchange (vazio = default)"
                  className="rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                />
                <input
                  type="text"
                  value={targetRoutingKey}
                  onChange={(e) => setTargetRoutingKey(e.target.value)}
                  placeholder="Target Routing Key"
                  className="rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                />
                <label className="flex items-center gap-1 text-fg-muted">
                  Rate/s:
                  <input
                    type="number"
                    value={throttleRate}
                    onChange={(e) => setThrottleRate(Number(e.target.value))}
                    className="w-16 rounded border border-line bg-shell px-2 py-1 font-mono text-fg"
                  />
                </label>
                <label className="flex items-center gap-1 text-fg-muted">
                  <input type="checkbox" checked={dryRun} onChange={(e) => setDryRun(e.target.checked)} />
                  Dry Run
                </label>
                <label className="flex items-center gap-1 text-fg-muted">
                  <input type="checkbox" checked={stripDeath} onChange={(e) => setStripDeath(e.target.checked)} />
                  {t('rabbitmq.clearXDeath')}
                </label>
              </div>

              {replayResult && (
                <div className="rounded-lg border border-ok/40 bg-ok/10 px-4 py-2.5 text-xs text-ok">
                  {replayResult.dryRun ? '[DRY RUN] ' : ''}
                  Tentadas: {replayResult.attempted} • Publicadas: {replayResult.published} • Falhas:{' '}
                  {replayResult.failed} ({replayResult.durationMs}ms)
                </div>
              )}

              <div className="space-y-2">
                {dlqGroups.map((g) => (
                  <div
                    key={g.groupKey}
                    className="flex items-center justify-between border border-line bg-panel p-4 text-xs"
                  >
                    <div>
                      <div className="font-mono font-semibold text-fg">
                        {g.reason} • origem: {g.originQueue} • rk: {g.routingKey}
                      </div>
                      <div className="mt-1 text-fg-muted">
                        {g.messageCount} mensagem(ns) • {g.totalDeaths} death(s) acumulado(s)
                      </div>
                    </div>
                    <button
                      type="button"
                      onClick={() => void handleReplayGroup(g.sampleMessageIds)}
                      className="flex items-center gap-1.5 rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                    >
                      <Send className="h-3.5 w-3.5" />
                      {dryRun ? t('rabbitmq.simulateReplay') : t('rabbitmq.sendBatch')}
                    </button>
                  </div>
                ))}
              </div>
            </div>
          )}

          {rabbitTab === 'livespy' && (
            <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
              <div className="flex flex-wrap items-center gap-2 border-b border-line p-3 text-xs">
                <select
                  value={selectedQueue}
                  onChange={(e) => setSelectedQueue(e.target.value)}
                  className="rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
                >
                  {queues.map((q) => (
                    <option key={q.name} value={q.name}>
                      {q.name}
                    </option>
                  ))}
                </select>
                <input
                  type="text"
                  value={spyFilter}
                  onChange={(e) => setSpyFilter(e.target.value)}
                  placeholder="Filtro Live Spy..."
                  className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 text-fg"
                />
                <button
                  type="button"
                  onClick={() => setSpyMessages([])}
                  className="rounded-lg border border-line bg-elevated px-3 py-1.5 text-fg hover:bg-hover"
                >
                  {t('rabbitmq.clear')}
                </button>
                <button
                  type="button"
                  onClick={() => void handleToggleLiveSpy()}
                  disabled={!selectedQueue}
                  className={`flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-semibold ${
                    spyActive ? 'bg-danger text-white' : 'bg-ok/20 text-ok hover:bg-ok/30'
                  }`}
                >
                  {spyActive ? <Square className="h-3 w-3" /> : <Play className="h-3 w-3" />}
                  {spyActive ? t('rabbitmq.stopLiveSpy') : t('rabbitmq.startLiveSpy')}
                </button>
              </div>

              <div className="space-y-3 border border-line bg-panel p-4">
                <VirtualMessageTable
                  rows={spyMessages}
                  getKey={(m) => m.id}
                  selectedKey={selectedSpy?.id}
                  onSelect={(m) => setSelectedSpy(m)}
                  heightClass="h-64"
                  emptyText={t('rabbitmq.liveSpyEmpty')}
                  columns={[
                    {
                      key: 'rk',
                      header: 'Routing Key',
                      defaultWidth: 160,
                      render: (m) => <span className="text-fg-muted">{m.routingKey}</span>,
                    },
                    {
                      key: 'payload',
                      header: 'Payload',
                      widthClass: 'min-w-[160px] flex-1',
                      render: (m) => m.payload.replace(/\s+/g, ' '),
                    },
                    {
                      key: 'size',
                      header: 'Size',
                      defaultWidth: 72,
                      align: 'right',
                      render: (m) => <span className="text-fg-muted">{m.sizeBytes}B</span>,
                    },
                  ]}
                />
                {selectedSpy && (
                  <div className="rounded-lg border border-line bg-shell p-3">
                    <PayloadViewer value={selectedSpy.payload} />
                  </div>
                )}
              </div>
            </div>
          )}

          {rabbitTab === 'topology' && (
            <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
              <div className="grid grid-cols-1 gap-3 border-b border-line p-3 text-xs xl:grid-cols-2">
                <div className="flex flex-wrap items-center gap-2">
                  <input
                    type="text"
                    value={newExName}
                    onChange={(e) => setNewExName(e.target.value)}
                    placeholder="Nova Exchange"
                    className="min-w-[140px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                  />
                  <select
                    value={newExType}
                    onChange={(e) =>
                      setNewExType(e.target.value as 'direct' | 'fanout' | 'topic' | 'headers')
                    }
                    className="shrink-0 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                  >
                    <option value="topic">topic</option>
                    <option value="direct">direct</option>
                    <option value="fanout">fanout</option>
                    <option value="headers">headers</option>
                  </select>
                  <button
                    type="button"
                    onClick={() => void handleCreateExchange()}
                    className="shrink-0 rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                  >
                    + Exchange
                  </button>
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <input
                    type="text"
                    value={bindSource}
                    onChange={(e) => setBindSource(e.target.value)}
                    placeholder="Exchange origem"
                    className="min-w-[120px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                  />
                  <input
                    type="text"
                    value={bindDest}
                    onChange={(e) => setBindDest(e.target.value)}
                    placeholder="Fila destino"
                    className="min-w-[120px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                  />
                  <input
                    type="text"
                    value={bindRk}
                    onChange={(e) => setBindRk(e.target.value)}
                    placeholder="Routing key"
                    className="min-w-[110px] flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
                  />
                  <button
                    type="button"
                    onClick={() => void handleCreateBinding()}
                    className="shrink-0 rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
                  >
                    + Binding
                  </button>
                </div>
              </div>

              <div className="border border-line bg-panel p-4">
                <h3 className="mb-3 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  Grafo Visual &amp; Bindings ({defaultVhost})
                </h3>
                {!topology ? (
                  <p className="text-xs text-fg-muted">{t('rabbitmq.loadingTopology')}</p>
                ) : (
                  <>
                    <TopologyGraphSvg topology={topology} />
                    <table className="w-full text-left font-mono text-xs">
                      <thead className="border-b border-line text-fg-muted">
                        <tr>
                          <th className="py-2">Exchange Origem</th>
                          <th className="py-2">Routing Key</th>
                          <th className="py-2">Destino</th>
                          <th className="py-2">Tipo</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-line">
                        {topology.bindings.map((b, i) => (
                          <tr key={`${b.source}-${b.destination}-${i}`}>
                            <td className="py-2 text-brand">{b.source}</td>
                            <td className="py-2 text-fg-muted">{b.routingKey || '(empty)'}</td>
                            <td className="py-2 text-fg">{b.destination}</td>
                            <td className="py-2 text-info">{b.destinationType}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </>
                )}
              </div>
            </div>
          )}

          {rabbitTab === 'health' && (
            <div className="flex h-full flex-1 flex-col overflow-hidden bg-panel xl:flex-row">
              <div
                style={{ width: `${healthLeftWidth}px` }}
                className="flex w-full shrink-0 flex-col overflow-y-auto p-3 xl:h-full xl:w-auto"
              >
                <h3 className="mb-3 flex items-center gap-1.5 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  <ShieldAlert className="h-3.5 w-3.5 text-warn" /> {t('rabbitmq.healthReport')}
                </h3>
                <div className="space-y-2">
                  {findings.length === 0 ? (
                    <p className="text-xs text-ok">{t('rabbitmq.noHealthAlerts')}</p>
                  ) : (
                    findings.map((f) => (
                      <div key={f.id} className="rounded-lg border border-line bg-shell p-3 text-xs">
                        <div className="flex items-center justify-between">
                          <span className="font-semibold text-fg">{f.title}</span>
                          <span
                            className={`rounded px-1.5 py-0.5 font-mono text-[10px] uppercase ${
                              f.severity === 'critical'
                                ? 'bg-danger/15 text-danger'
                                : f.severity === 'warning'
                                  ? 'bg-warn/15 text-warn'
                                  : 'bg-info/15 text-info'
                            }`}
                          >
                            {f.severity}
                          </span>
                        </div>
                        <div className="mt-1 font-mono text-[11px] text-fg-muted">{f.targetName}</div>
                        <p className="mt-1 text-fg-muted">{f.detail}</p>
                      </div>
                    ))
                  )}
                </div>
              </div>

              <div className="hidden xl:flex">
                <SplitResizer
                  direction="vertical"
                  currentSize={healthLeftWidth}
                  onResize={setHealthLeftWidth}
                  onReset={resetHealthLeftWidth}
                />
              </div>

              <div className="flex min-w-0 flex-1 flex-col overflow-hidden p-3">
                <h3 className="mb-3 shrink-0 text-xs font-semibold uppercase tracking-wider text-fg-muted">
                  {t('rabbitmq.drainForecast')}
                </h3>
                <div className="min-h-0 flex-1 overflow-hidden">
                  <VirtualMessageTable
                    rows={forecasts}
                    getKey={(f) => f.queue}
                    heightClass="h-full"
                    emptyText={t('rabbitmq.noDrainQueues')}
                    columns={[
                      {
                        key: 'queue',
                        header: 'Fila',
                        defaultWidth: 180,
                        render: (f) => <span className="text-fg">{f.queue}</span>,
                      },
                      {
                        key: 'ready',
                        header: 'Ready',
                        defaultWidth: 90,
                        align: 'right',
                        render: (f) => f.messagesReady,
                      },
                      {
                        key: 'net',
                        header: 'Net/s',
                        defaultWidth: 90,
                        align: 'right',
                        render: (f) => f.netDrainRatePerSec.toFixed(1),
                      },
                      {
                        key: 'status',
                        header: 'Status / ETA',
                        widthClass: 'min-w-[140px] flex-1',
                        render: (f) =>
                          f.status === 'draining' && f.estimatedSecondsToDrain !== null
                            ? `~${f.estimatedSecondsToDrain}s`
                            : f.status,
                      },
                    ]}
                  />
                </div>
              </div>
            </div>
          )}
          {rabbitTab === 'utilities' && (
            <UtilitiesPanel
              defaultHost="localhost"
              defaultPort={5672}
              storageKey="messagesmith-rabbit-utilities-w"
            />
          )}
            </>
          )}
        </div>
      </div>
    </div>
  );
}
