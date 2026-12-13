import { useEffect, useState } from 'react';
import { RefreshCw, Pause, Play, RotateCcw, Trash2, Plus } from 'lucide-react';
import type { KafkaConnectorSummary } from '@shared/types';

export function KafkaConnectTab({
  brokerId,
  onError,
}: {
  brokerId: string;
  onError: (msg: string | null) => void;
}) {
  const [loading, setLoading] = useState(false);
  const [connectors, setConnectors] = useState<KafkaConnectorSummary[]>([]);

  const [newName, setNewName] = useState('');
  const [newConfigJson, setNewConfigJson] = useState(
    JSON.stringify(
      {
        'connector.class': 'org.apache.kafka.connect.file.FileStreamSinkConnector',
        'tasks.max': '1',
        topics: 'orders',
      },
      null,
      2,
    ),
  );

  const load = async () => {
    const api = window.messagesmith;
    if (!api) return;
    setLoading(true);
    onError(null);
    const res = await api.kafka.listConnectors(brokerId);
    if (res.ok && res.data) setConnectors(res.data);
    else onError(res.error ?? 'Erro ao listar Kafka Connect');
    setLoading(false);
  };

  useEffect(() => {
    void load();
  }, [brokerId]);

  const handleAction = async (
    c: KafkaConnectorSummary,
    action: 'pause' | 'resume' | 'restart' | 'restart_failed_tasks' | 'reset_offsets' | 'delete',
  ) => {
    const res = await window.messagesmith?.kafka.connectorAction(brokerId, {
      clusterId: c.clusterId,
      name: c.name,
      action,
    });
    if (res?.ok) void load();
    else if (res && !res.ok) onError(res.error ?? `Erro ao executar ${action}`);
  };

  const handleUpsert = async () => {
    if (!newName.trim() || !window.messagesmith) return;
    try {
      const config = JSON.parse(newConfigJson) as Record<string, string>;
      const clusterId = connectors[0]?.clusterId ?? 'default-connect';
      const res = await window.messagesmith.kafka.upsertConnector(brokerId, {
        clusterId,
        name: newName.trim(),
        config,
      });
      if (res.ok) {
        setNewName('');
        void load();
      } else {
        onError(res.error ?? 'Erro ao criar/atualizar conector');
      }
    } catch {
      onError('JSON de configuração do conector inválido.');
    }
  };

  return (
    <div className="flex h-full w-full flex-col overflow-hidden bg-panel">
      {/* Criar / Editar conector */}
      <div className="border-b border-line p-3 text-xs">
        <div className="mb-2 flex items-center gap-2">
          <input
            type="text"
            value={newName}
            onChange={(e) => setNewName(e.target.value)}
            placeholder="Nome do conector (criar ou atualizar)"
            className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
          />
          <button
            type="button"
            onClick={() => void handleUpsert()}
            className="flex items-center gap-1 rounded-lg bg-forge-gradient px-3 py-1.5 font-semibold text-white hover:opacity-95"
          >
            <Plus className="h-3.5 w-3.5" /> Salvar Conector
          </button>
        </div>
        <textarea
          rows={3}
          value={newConfigJson}
          onChange={(e) => setNewConfigJson(e.target.value)}
          className="w-full rounded-lg border border-line bg-shell p-2 font-mono text-[11px] text-fg focus:border-brand focus:outline-none"
        />
      </div>

      {/* Tabela de conectores */}
      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        <div className="mb-3 flex items-center justify-between">
          <h3 className="text-xs font-semibold uppercase tracking-wider text-fg-muted">Conectores</h3>
          <button
            type="button"
            onClick={() => void load()}
            className="rounded p-1 text-fg-muted hover:bg-hover hover:text-fg"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loading ? 'animate-spin' : ''}`} />
          </button>
        </div>
        <table className="w-full text-left font-mono text-xs">
          <thead className="border-b border-line text-fg-muted">
            <tr>
              <th className="py-2">Nome</th>
              <th className="py-2">Tipo</th>
              <th className="py-2">Estado</th>
              <th className="py-2">Tasks</th>
              <th className="py-2 text-right">Ações</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-line">
            {connectors.map((c) => (
              <tr key={`${c.clusterId}-${c.name}`}>
                <td className="py-2">
                  <div className="font-semibold text-fg">{c.name}</div>
                  <div className="text-[10px] text-fg-muted">{c.connectorClass}</div>
                </td>
                <td className="py-2">{c.type}</td>
                <td className={`py-2 ${c.state === 'RUNNING' ? 'text-ok' : 'text-danger'}`}>{c.state}</td>
                <td className="py-2">
                  {c.tasksRunning}/{c.tasksTotal}
                </td>
                <td className="py-2">
                  <div className="flex justify-end gap-1">
                    {c.state === 'PAUSED' ? (
                      <button
                        type="button"
                        title="Retomar"
                        onClick={() => void handleAction(c, 'resume')}
                        className="rounded border border-line bg-elevated p-1 text-ok hover:bg-hover"
                      >
                        <Play className="h-3.5 w-3.5" />
                      </button>
                    ) : (
                      <button
                        type="button"
                        title="Pausar"
                        onClick={() => void handleAction(c, 'pause')}
                        className="rounded border border-line bg-elevated p-1 text-warn hover:bg-hover"
                      >
                        <Pause className="h-3.5 w-3.5" />
                      </button>
                    )}
                    <button
                      type="button"
                      title="Reiniciar Conector"
                      onClick={() => void handleAction(c, 'restart')}
                      className="rounded border border-line bg-elevated p-1 text-fg hover:bg-hover"
                    >
                      <RotateCcw className="h-3.5 w-3.5" />
                    </button>
                    <button
                      type="button"
                      title="Excluir Conector"
                      onClick={() => void handleAction(c, 'delete')}
                      className="rounded border border-line bg-elevated p-1 text-danger hover:bg-hover"
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
