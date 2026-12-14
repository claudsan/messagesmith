import { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Activity, Trash2 } from 'lucide-react';
import { PayloadViewer } from '@/components/common/PayloadViewer';
import { SplitResizer, useResizablePane } from '@/components/common/SplitResizer';
import { VirtualMessageTable } from '@/components/common/VirtualMessageTable';
import type { AppLogEntry, DataMaskingRule, NetworkDiagnosticResult } from '@shared/types';

export function UtilitiesPanel({
  defaultHost = 'localhost',
  defaultPort = 9092,
  storageKey = 'messagesmith-utilities-w',
}: {
  defaultHost?: string;
  defaultPort?: number;
  storageKey?: string;
}) {
  const { t } = useTranslation();
  const { size: leftWidth, updateSize: setLeftWidth, resetSize: resetLeftWidth } =
    useResizablePane(storageKey, 460, 280, 900);

  const [diagHost, setDiagHost] = useState(defaultHost);
  const [diagPort, setDiagPort] = useState(defaultPort);
  const [diagTls, setDiagTls] = useState(false);
  const [diagResult, setDiagResult] = useState<NetworkDiagnosticResult | null>(null);

  const [maskingRules, setMaskingRules] = useState<DataMaskingRule[]>([]);
  const [newMaskPath, setNewMaskPath] = useState('');
  const [globalTimeoutMs, setGlobalTimeoutMs] = useState(10000);
  const [proxyUrl, setProxyUrl] = useState('');
  const [logs, setLogs] = useState<AppLogEntry[]>([]);

  useEffect(() => {
    void window.messagesmith?.prefs.listLogs().then(setLogs);
    void window.messagesmith?.prefs.get().then((p) => {
      setMaskingRules(p.dataMaskingRules);
      setGlobalTimeoutMs(p.globalRequestTimeoutMs);
      setProxyUrl(p.proxyUrl ?? '');
    });
  }, []);

  const handleDiagnose = async () => {
    const res = await window.messagesmith?.prefs.diagnoseNetwork(diagHost, diagPort, diagTls);
    if (res) setDiagResult(res);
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

  const handleSaveGlobalPrefs = async () => {
    await window.messagesmith?.prefs.update({
      globalRequestTimeoutMs: globalTimeoutMs,
      proxyUrl: proxyUrl.trim() || undefined,
    });
  };

  const handleResetPrefs = async () => {
    if (!window.messagesmith) return;
    const prefs = await window.messagesmith.prefs.update({
      globalRequestTimeoutMs: 10000,
      proxyUrl: undefined,
    });
    setGlobalTimeoutMs(prefs.globalRequestTimeoutMs);
    setProxyUrl(prefs.proxyUrl ?? '');
  };

  return (
    <div className="flex h-full flex-1 flex-col overflow-hidden bg-panel xl:flex-row">
      <div
        style={{ width: `${leftWidth}px` }}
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
            {t('common.test')}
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
              placeholder="$.cpf / $.user.password"
              className="flex-1 rounded-lg border border-line bg-shell px-3 py-1.5 font-mono text-fg"
            />
            <button
              type="button"
              onClick={() => void handleAddMaskRule()}
              className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
            >
              + {t('common.rule')}
            </button>
          </div>
          <div className="mt-2 space-y-1">
            {maskingRules.map((r) => (
              <div
                key={r.id}
                className="flex items-center justify-between rounded border border-line bg-shell px-2.5 py-1 font-mono text-[11px]"
              >
                <span>
                  {r.fieldPaths.join(', ')} ({r.strategy})
                </span>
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
              placeholder="Proxy URL"
              className="flex-1 rounded-lg border border-line bg-shell px-2.5 py-1.5 font-mono text-fg"
            />
            <button
              type="button"
              onClick={() => void handleSaveGlobalPrefs()}
              className="rounded-lg bg-brand px-3 py-1.5 font-semibold text-white hover:bg-brand-hover"
            >
              {t('common.save')}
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
          currentSize={leftWidth}
          onResize={setLeftWidth}
          onReset={resetLeftWidth}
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
            emptyText={t('common.noEvents')}
            columns={[
              {
                key: 'time',
                header: t('common.time'),
                defaultWidth: 88,
                render: (l) => <span className="text-fg-muted">{l.timestamp.slice(11, 19)}</span>,
              },
              {
                key: 'level',
                header: t('common.level'),
                defaultWidth: 72,
                render: (l) => (
                  <span className={l.level === 'error' ? 'text-danger' : 'text-ok'}>
                    {l.level.toUpperCase()}
                  </span>
                ),
              },
              {
                key: 'message',
                header: t('common.message'),
                widthClass: 'min-w-[200px] flex-1',
                render: (l) => l.message,
              },
            ]}
          />
        </div>
      </div>
    </div>
  );
}
