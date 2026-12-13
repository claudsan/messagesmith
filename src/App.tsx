import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { TitleBar } from '@/components/layout/TitleBar';
import { BrokerSidebar } from '@/components/layout/BrokerSidebar';
import { KafkaWorkspace } from '@/components/kafka/KafkaWorkspace';
import { RabbitWorkspace } from '@/components/rabbitmq/RabbitWorkspace';
import { NewConnectionModal } from '@/components/modals/NewConnectionModal';
import { useAppStore } from '@/store/useAppStore';
import logoDark from '@/assets/brand/logo-transparente.png';
import logoLight from '@/assets/brand/logo-white.png';

export function App() {
  const { t } = useTranslation();
  const {
    theme,
    fontSize,
    activeModule,
    brokers,
    activeBrokerId,
    loadBrokers,
    setBrokerStatus,
    setFontSize,
    setNewConnectionOpen,
  } = useAppStore();

  useEffect(() => {
    document.documentElement.setAttribute('data-theme', theme);
  }, [theme]);

  useEffect(() => {
    document.documentElement.style.setProperty('--app-font-size', `${fontSize}px`);
  }, [fontSize]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (!e.ctrlKey && !e.metaKey) return;
      if (e.key === '=' || e.key === '+') {
        e.preventDefault();
        setFontSize(fontSize + 1);
      } else if (e.key === '-') {
        e.preventDefault();
        setFontSize(fontSize - 1);
      } else if (e.key === '0') {
        e.preventDefault();
        setFontSize(15);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [fontSize, setFontSize]);

  useEffect(() => {
    void loadBrokers();
    const unsub = window.messagesmith?.brokers.onStatusChange((ev) => {
      setBrokerStatus(ev.brokerId, ev.status, ev.error);
    });
    return () => unsub?.();
  }, [loadBrokers, setBrokerStatus]);

  const activeBroker = brokers.find((b) => b.id === activeBrokerId && b.kind === activeModule);

  return (
    <div className="flex h-screen w-screen flex-col overflow-hidden bg-shell text-fg">
      <TitleBar />

      <div className="flex flex-1 overflow-hidden">
        <BrokerSidebar />

        {activeBroker ? (
          activeModule === 'kafka' ? (
            <KafkaWorkspace broker={activeBroker} />
          ) : (
            <RabbitWorkspace broker={activeBroker} />
          )
        ) : (
          <main className="flex flex-1 flex-col items-center justify-center p-8 text-center">
            <img
              src={theme === 'dark' ? logoDark : logoLight}
              alt="MessageSmith"
              className="mb-4 h-24 w-auto object-contain"
            />
            <h2 className="text-base font-semibold text-fg">
              {t('app.noBrokerSelected', { broker: activeModule === 'kafka' ? 'Kafka' : 'RabbitMQ' })}
            </h2>
            <p className="mt-1 max-w-md text-xs text-fg-muted">
              {t('app.noBrokerHint')}
            </p>
            <button
              type="button"
              onClick={() => setNewConnectionOpen(true)}
              className="mt-4 rounded-lg bg-forge-gradient px-4 py-2 text-xs font-semibold text-white shadow-brand hover:opacity-95"
            >
              {t('app.newConnection')}
            </button>
          </main>
        )}
      </div>

      <NewConnectionModal />
    </div>
  );
}
