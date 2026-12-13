import { Plus, Plug, Unplug, Trash2, ShieldAlert, Loader2, Pencil, Radio, Layers } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { SplitResizer, useResizablePane } from '@/components/common/SplitResizer';
import { useAppStore } from '@/store/useAppStore';
import type { ConnectionStatus, EnvironmentTag } from '@shared/types';

const ENV_BADGE: Record<EnvironmentTag, string> = {
  local: 'bg-info/15 text-info border-info/30',
  dev: 'bg-ok/15 text-ok border-ok/30',
  staging: 'bg-warn/15 text-warn border-warn/30',
  prod: 'bg-danger/15 text-danger border-danger/30',
  custom: 'bg-elevated text-fg-muted border-line',
};

const STATUS_DOT: Record<ConnectionStatus, string> = {
  disconnected: 'bg-fg-subtle',
  connecting: 'bg-warn animate-pulse',
  connected: 'bg-ok',
  error: 'bg-danger',
};

export function BrokerSidebar() {
  const { t } = useTranslation();
  const { size: sidebarWidth, updateSize: setSidebarWidth, resetSize: resetSidebarWidth } = useResizablePane(
    'messagesmith-sidebar-w',
    256,
    200,
    440,
  );
  const {
    brokers,
    activeBrokerId,
    statuses,
    connectionErrors,
    setActiveBrokerId,
    setNewConnectionOpen,
    connectBroker,
    disconnectBroker,
    deleteBroker,
  } = useAppStore();

  return (
    <div className="flex shrink-0">
      <aside
        style={{ width: `${sidebarWidth}px` }}
        className="flex shrink-0 flex-col bg-panel"
      >
      <div className="flex items-center justify-between border-b border-line px-3 py-2.5">
        <span className="text-xs font-semibold uppercase tracking-wider text-fg-muted">
          {t('sidebar.profilesAll')}
        </span>
        <button
          type="button"
          onClick={() => setNewConnectionOpen(true)}
          className="flex items-center gap-1 rounded-md bg-brand/15 px-2 py-1 text-xs font-medium text-brand hover:bg-brand/25"
        >
          <Plus className="h-3.5 w-3.5" />
          {t('sidebar.new')}
        </button>
      </div>

      <div className="flex-1 space-y-1 overflow-y-auto p-2">
        {brokers.length === 0 ? (
          <div className="rounded-lg border border-dashed border-line p-4 text-center text-xs text-fg-muted">
            {t('sidebar.emptyAll')}
          </div>
        ) : (
          brokers.map((broker) => {
            const status = statuses[broker.id] ?? 'disconnected';
            const connError = connectionErrors[broker.id];
            const isActive = broker.id === activeBrokerId;
            const endpoint =
              broker.config.kind === 'kafka'
                ? broker.config.bootstrapServers[0]
                : broker.config.amqpUrl;

            return (
              <div
                key={broker.id}
                onClick={() => setActiveBrokerId(broker.id)}
                className={`group cursor-pointer rounded-lg border p-2.5 transition-colors ${
                  isActive
                    ? 'border-brand/50 bg-elevated'
                    : 'border-transparent bg-transparent hover:border-line hover:bg-hover/60'
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <div className="flex min-w-0 items-center gap-2">
                    <span className={`h-2 w-2 shrink-0 rounded-full ${STATUS_DOT[status]}`} />
                    <span className="truncate text-xs font-semibold text-fg">{broker.name}</span>
                  </div>
                  <span
                    className={`shrink-0 rounded border px-1.5 py-0.5 font-mono text-[10px] uppercase ${ENV_BADGE[broker.environment]}`}
                  >
                    {broker.environment}
                  </span>
                </div>

                <div className="mt-1 flex items-center justify-between gap-2">
                  <span className="truncate font-mono text-[11px] text-fg-muted">{endpoint}</span>
                  <span
                    className={`inline-flex shrink-0 items-center gap-1 rounded px-1.5 py-0.5 font-mono text-[9px] font-semibold uppercase ${
                      broker.kind === 'kafka'
                        ? 'bg-brand-soft text-brand'
                        : 'bg-info/15 text-info'
                    }`}
                  >
                    {broker.kind === 'kafka' ? (
                      <Radio className="h-2.5 w-2.5" />
                    ) : (
                      <Layers className="h-2.5 w-2.5" />
                    )}
                    {broker.kind === 'kafka' ? 'Kafka' : 'RabbitMQ'}
                  </span>
                </div>

                {status === 'error' && (
                  <div
                    className="mt-1.5 truncate rounded bg-danger/10 px-1.5 py-0.5 font-mono text-[10px] text-danger"
                    title={connError || t('sidebar.connectFailed')}
                  >
                    {connError || t('sidebar.connectFailed')}
                  </div>
                )}

                <div className="mt-2 flex items-center justify-between opacity-90 group-hover:opacity-100">
                  <div className="flex items-center gap-1.5">
                    {status === 'connected' ? (
                      <button
                        type="button"
                        onClick={(e) => {
                          e.stopPropagation();
                          void disconnectBroker(broker.id);
                        }}
                        className="flex items-center gap-1 rounded bg-elevated px-2 py-0.5 text-[11px] text-fg-muted hover:text-fg"
                      >
                        <Unplug className="h-3 w-3" />
                        {t('sidebar.disconnect')}
                      </button>
                    ) : (
                      <button
                        type="button"
                        disabled={status === 'connecting'}
                        onClick={(e) => {
                          e.stopPropagation();
                          void connectBroker(broker.id);
                        }}
                        className="flex items-center gap-1 rounded bg-ok/15 px-2 py-0.5 text-[11px] text-ok hover:bg-ok/25 disabled:opacity-60"
                      >
                        {status === 'connecting' ? (
                          <Loader2 className="h-3 w-3 animate-spin" />
                        ) : (
                          <Plug className="h-3 w-3" />
                        )}
                        {status === 'connecting' ? t('sidebar.connecting') : t('sidebar.connect')}
                      </button>
                    )}
                    {broker.readOnlyMode && (
                      <span title={t('sidebar.readOnly')} className="text-warn">
                        <ShieldAlert className="h-3.5 w-3.5" />
                      </span>
                    )}
                  </div>

                  <div className="flex items-center gap-0.5">
                    <button
                      type="button"
                      onClick={(e) => {
                        e.stopPropagation();
                        setNewConnectionOpen(true, broker);
                      }}
                      className="rounded p-1 text-fg-subtle opacity-0 hover:bg-hover hover:text-fg group-hover:opacity-100"
                      title={t('sidebar.editProfile')}
                    >
                      <Pencil className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      onClick={(e) => {
                        e.stopPropagation();
                        void deleteBroker(broker.id);
                      }}
                      className="rounded p-1 text-fg-subtle opacity-0 hover:bg-danger/15 hover:text-danger group-hover:opacity-100"
                      title={t('sidebar.deleteProfile')}
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>
                </div>
              </div>
            );
          })
        )}
      </div>
    </aside>
      <SplitResizer
        direction="vertical"
        currentSize={sidebarWidth}
        onResize={setSidebarWidth}
        onReset={resetSidebarWidth}
      />
    </div>
  );
}
