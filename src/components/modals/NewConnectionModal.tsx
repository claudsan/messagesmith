import { useEffect, useState } from 'react';
import { X, CheckCircle2, AlertCircle, Loader2 } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useAppStore } from '@/store/useAppStore';
import type {
  BrokerKind,
  BrokerProfile,
  ConnectionTestResult,
  EnvironmentTag,
  KafkaSaslMechanism,
  KafkaSecurityProtocol,
} from '@shared/types';

export function NewConnectionModal() {
  const { t } = useTranslation();
  const { isNewConnectionOpen, editingBroker, setNewConnectionOpen, activeModule, saveBroker } = useAppStore();

  const [kind, setKind] = useState<BrokerKind>(activeModule);
  const [name, setName] = useState('');
  const [environment, setEnvironment] = useState<EnvironmentTag>('local');
  const [bootstrap, setBootstrap] = useState('localhost:9092');
  const [protocol, setProtocol] = useState<KafkaSecurityProtocol>('PLAINTEXT');
  const [saslMechanism, setSaslMechanism] = useState<KafkaSaslMechanism>('PLAIN');
  const [caPath, setCaPath] = useState('');
  const [certPath, setCertPath] = useState('');
  const [keyPath, setKeyPath] = useState('');
  const [rejectUnauthorized, setRejectUnauthorized] = useState(true);
  const [schemaRegistryUrl, setSchemaRegistryUrl] = useState('');
  const [connectUrl, setConnectUrl] = useState('');
  const [ksqlDbUrl, setKsqlDbUrl] = useState('');
  const [amqpUrl, setAmqpUrl] = useState('amqp://localhost:5672');
  const [managementUrl, setManagementUrl] = useState('http://localhost:15672');
  const [vhost, setVhost] = useState('/');
  const [username, setUsername] = useState('guest');
  const [password, setPassword] = useState('');
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<ConnectionTestResult | null>(null);

  useEffect(() => {
    if (!isNewConnectionOpen) return;
    setTestResult(null);
    setPassword('');
    if (editingBroker) {
      setKind(editingBroker.kind);
      setName(editingBroker.name);
      setEnvironment(editingBroker.environment);
      if (editingBroker.config.kind === 'kafka') {
        setBootstrap(editingBroker.config.bootstrapServers.join(', '));
        setProtocol(editingBroker.config.securityProtocol);
        setSaslMechanism(editingBroker.config.sasl?.mechanism ?? 'PLAIN');
        setUsername(editingBroker.config.sasl?.username ?? '');
        setCaPath(editingBroker.config.tls?.caPath ?? '');
        setCertPath(editingBroker.config.tls?.certPath ?? '');
        setKeyPath(editingBroker.config.tls?.keyPath ?? '');
        setRejectUnauthorized(editingBroker.config.tls?.rejectUnauthorized ?? true);
        setSchemaRegistryUrl(editingBroker.config.schemaRegistry?.url ?? '');
        setConnectUrl(editingBroker.config.connectEndpoints?.[0]?.url ?? '');
        setKsqlDbUrl(editingBroker.config.ksqlDb?.url ?? '');
      } else {
        setAmqpUrl(editingBroker.config.amqpUrl);
        setManagementUrl(editingBroker.config.managementUrl);
        setVhost(editingBroker.config.vhost);
        setUsername(editingBroker.config.username);
      }
    } else {
      setKind(activeModule);
      setName('');
      setEnvironment('local');
      setBootstrap('localhost:9092');
      setProtocol('PLAINTEXT');
      setAmqpUrl('amqp://localhost:5672');
      setManagementUrl('http://localhost:15672');
      setVhost('/');
      setUsername('guest');
    }
  }, [isNewConnectionOpen, editingBroker, activeModule]);

  if (!isNewConnectionOpen) return null;

  const useSasl = protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL';
  const useTls = protocol === 'SSL' || protocol === 'SASL_SSL';

  const buildProfile = (): BrokerProfile => {
    const now = new Date().toISOString();
    return {
      id: editingBroker?.id ?? `broker_${Date.now()}`,
      name: name.trim() || (kind === 'kafka' ? 'Novo Cluster Kafka' : 'Novo Broker RabbitMQ'),
      kind,
      environment,
      config:
        kind === 'kafka'
          ? {
              kind: 'kafka',
              bootstrapServers: bootstrap
                .split(',')
                .map((s) => s.trim())
                .filter(Boolean),
              clientId: 'messagesmith',
              securityProtocol: protocol,
              sasl: useSasl
                ? {
                    mechanism: saslMechanism,
                    username: username.trim() || undefined,
                  }
                : undefined,
              tls: useTls
                ? {
                    enabled: true,
                    format: 'PEM',
                    caPath: caPath.trim() || undefined,
                    certPath: certPath.trim() || undefined,
                    keyPath: keyPath.trim() || undefined,
                    rejectUnauthorized,
                  }
                : undefined,
              schemaRegistry: schemaRegistryUrl.trim()
                ? { provider: 'confluent', url: schemaRegistryUrl.trim() }
                : undefined,
              connectEndpoints: connectUrl.trim()
                ? [{ id: 'default-connect', name: 'Default Connect', url: connectUrl.trim() }]
                : undefined,
              ksqlDb: ksqlDbUrl.trim() ? { url: ksqlDbUrl.trim() } : undefined,
              requestTimeoutMs: 10_000,
              connectionTimeoutMs: 5_000,
            }
          : {
              kind: 'rabbitmq',
              amqpUrl: amqpUrl.trim(),
              managementUrl: managementUrl.trim(),
              vhost: vhost.trim() || '/',
              username: username.trim() || 'guest',
              useAmqps: amqpUrl.startsWith('amqps://'),
              heartbeatSec: 30,
              requestTimeoutMs: 10_000,
            },
      createdAt: now,
      updatedAt: now,
    };
  };

  const handleTest = async () => {
    setTesting(true);
    setTestResult(null);
    const profile = buildProfile();
    const res = await window.messagesmith?.brokers.test(profile, { password: password || undefined });
    setTestResult(
      res ?? {
        ok: false,
        latencyMs: 0,
        error: 'Bridge Electron indisponível no navegador puro.',
        diagnostics: [],
      },
    );
    setTesting(false);
  };

  const handleSave = async () => {
    await saveBroker(buildProfile(), { password: password || undefined });
    setNewConnectionOpen(false);
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 p-4 backdrop-blur-sm">
      <div className="w-full max-w-lg rounded-xl border border-line bg-panel shadow-panel">
        <div className="flex items-center justify-between border-b border-line px-5 py-3.5">
          <h2 className="text-sm font-semibold text-fg">
            {editingBroker ? t('modal.editTitle', { name: editingBroker.name }) : t('modal.newTitle')}
          </h2>
          <button
            type="button"
            onClick={() => setNewConnectionOpen(false)}
            className="rounded p-1 text-fg-muted hover:bg-hover hover:text-fg"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="space-y-4 p-5 text-xs">
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="mb-1 block text-fg-muted">Tipo de Broker</label>
              <select
                value={kind}
                onChange={(e) => setKind(e.target.value as BrokerKind)}
                className="w-full rounded-lg border border-line bg-shell px-3 py-2 text-fg focus:border-brand focus:outline-none"
              >
                <option value="kafka">Apache Kafka</option>
                <option value="rabbitmq">RabbitMQ (AMQP + Management)</option>
              </select>
            </div>
            <div>
              <label className="mb-1 block text-fg-muted">Ambiente</label>
              <select
                value={environment}
                onChange={(e) => setEnvironment(e.target.value as EnvironmentTag)}
                className="w-full rounded-lg border border-line bg-shell px-3 py-2 text-fg focus:border-brand focus:outline-none"
              >
                <option value="local">local</option>
                <option value="dev">dev</option>
                <option value="staging">staging</option>
                <option value="prod">prod</option>
              </select>
            </div>
          </div>

          <div>
            <label className="mb-1 block text-fg-muted">Nome do Perfil</label>
            <input
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder={kind === 'kafka' ? 'Ex.: Prod MSK / Local Kafka' : 'Ex.: Staging RabbitMQ'}
              className="w-full rounded-lg border border-line bg-shell px-3 py-2 text-fg focus:border-brand focus:outline-none"
            />
          </div>

          {kind === 'kafka' ? (
            <>
              <div>
                <label className="mb-1 block text-fg-muted">Bootstrap Servers (separados por vírgula)</label>
                <input
                  type="text"
                  value={bootstrap}
                  onChange={(e) => setBootstrap(e.target.value)}
                  className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                />
              </div>
              <div>
                <label className="mb-1 block text-fg-muted">Security Protocol</label>
                <select
                  value={protocol}
                  onChange={(e) => setProtocol(e.target.value as KafkaSecurityProtocol)}
                  className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                >
                  <option value="PLAINTEXT">PLAINTEXT</option>
                  <option value="SSL">SSL</option>
                  <option value="SASL_PLAINTEXT">SASL_PLAINTEXT</option>
                  <option value="SASL_SSL">SASL_SSL</option>
                </select>
              </div>
              {useSasl && (
                <div className="grid grid-cols-3 gap-2">
                  <div>
                    <label className="mb-1 block text-fg-muted">SASL Mechanism</label>
                    <select
                      value={saslMechanism}
                      onChange={(e) => setSaslMechanism(e.target.value as KafkaSaslMechanism)}
                      className="w-full rounded-lg border border-line bg-shell px-2.5 py-2 font-mono text-fg"
                    >
                      <option value="PLAIN">PLAIN</option>
                      <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
                      <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
                    </select>
                  </div>
                  <div>
                    <label className="mb-1 block text-fg-muted">Usuário</label>
                    <input
                      type="text"
                      value={username}
                      onChange={(e) => setUsername(e.target.value)}
                      className="w-full rounded-lg border border-line bg-shell px-2.5 py-2 font-mono text-fg"
                    />
                  </div>
                  <div>
                    <label className="mb-1 block text-fg-muted">Senha (safeStorage)</label>
                    <input
                      type="password"
                      value={password}
                      onChange={(e) => setPassword(e.target.value)}
                      className="w-full rounded-lg border border-line bg-shell px-2.5 py-2 font-mono text-fg"
                    />
                  </div>
                </div>
              )}
              {useTls && (
                <div className="space-y-2 rounded-lg border border-line bg-shell/60 p-2.5">
                  <div className="grid grid-cols-3 gap-2">
                    <input
                      type="text"
                      value={caPath}
                      onChange={(e) => setCaPath(e.target.value)}
                      placeholder="CA Path (.pem)"
                      className="rounded border border-line bg-shell px-2 py-1.5 font-mono text-[11px] text-fg"
                    />
                    <input
                      type="text"
                      value={certPath}
                      onChange={(e) => setCertPath(e.target.value)}
                      placeholder="Cert Path (.pem)"
                      className="rounded border border-line bg-shell px-2 py-1.5 font-mono text-[11px] text-fg"
                    />
                    <input
                      type="text"
                      value={keyPath}
                      onChange={(e) => setKeyPath(e.target.value)}
                      placeholder="Key Path (.key)"
                      className="rounded border border-line bg-shell px-2 py-1.5 font-mono text-[11px] text-fg"
                    />
                  </div>
                  <label className="flex items-center gap-1.5 text-[11px] text-fg-muted">
                    <input
                      type="checkbox"
                      checked={rejectUnauthorized}
                      onChange={(e) => setRejectUnauthorized(e.target.checked)}
                    />
                    Verificar certificado SSL (rejectUnauthorized)
                  </label>
                </div>
              )}
              <div className="grid grid-cols-3 gap-2">
                <div>
                  <label className="mb-1 block text-fg-muted">Schema Registry URL</label>
                  <input
                    type="text"
                    value={schemaRegistryUrl}
                    onChange={(e) => setSchemaRegistryUrl(e.target.value)}
                    placeholder="http://localhost:8081"
                    className="w-full rounded-lg border border-line bg-shell px-2.5 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
                <div>
                  <label className="mb-1 block text-fg-muted">Kafka Connect URL</label>
                  <input
                    type="text"
                    value={connectUrl}
                    onChange={(e) => setConnectUrl(e.target.value)}
                    placeholder="http://localhost:8083"
                    className="w-full rounded-lg border border-line bg-shell px-2.5 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
                <div>
                  <label className="mb-1 block text-fg-muted">ksqlDB URL</label>
                  <input
                    type="text"
                    value={ksqlDbUrl}
                    onChange={(e) => setKsqlDbUrl(e.target.value)}
                    placeholder="http://localhost:8088"
                    className="w-full rounded-lg border border-line bg-shell px-2.5 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
              </div>
            </>
          ) : (
            <>
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="mb-1 block text-fg-muted">AMQP URL</label>
                  <input
                    type="text"
                    value={amqpUrl}
                    onChange={(e) => setAmqpUrl(e.target.value)}
                    className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
                <div>
                  <label className="mb-1 block text-fg-muted">Management HTTP URL</label>
                  <input
                    type="text"
                    value={managementUrl}
                    onChange={(e) => setManagementUrl(e.target.value)}
                    className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
              </div>
              <div className="grid grid-cols-3 gap-3">
                <div>
                  <label className="mb-1 block text-fg-muted">vHost</label>
                  <input
                    type="text"
                    value={vhost}
                    onChange={(e) => setVhost(e.target.value)}
                    className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
                <div>
                  <label className="mb-1 block text-fg-muted">Usuário</label>
                  <input
                    type="text"
                    value={username}
                    onChange={(e) => setUsername(e.target.value)}
                    className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
                <div>
                  <label className="mb-1 block text-fg-muted">Senha (safeStorage)</label>
                  <input
                    type="password"
                    value={password}
                    onChange={(e) => setPassword(e.target.value)}
                    className="w-full rounded-lg border border-line bg-shell px-3 py-2 font-mono text-fg focus:border-brand focus:outline-none"
                  />
                </div>
              </div>
            </>
          )}

          {testResult && (
            <div
              className={`flex items-start gap-2 rounded-lg border p-3 ${
                testResult.ok
                  ? 'border-ok/40 bg-ok/10 text-ok'
                  : 'border-danger/40 bg-danger/10 text-danger'
              }`}
            >
              {testResult.ok ? (
                <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0" />
              ) : (
                <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              )}
              <div>
                <div className="font-semibold">
                  {testResult.ok ? `Conexão validada (${testResult.latencyMs}ms)` : 'Falha na conexão'}
                </div>
                <div className="mt-0.5 text-[11px] opacity-90">
                  {testResult.diagnostics[0]?.detail ?? testResult.error}
                </div>
              </div>
            </div>
          )}
        </div>

        <div className="flex items-center justify-between border-t border-line px-5 py-3.5">
          <button
            type="button"
            onClick={() => void handleTest()}
            disabled={testing}
            className="flex items-center gap-1.5 rounded-lg border border-line bg-elevated px-3 py-1.5 text-xs font-medium text-fg hover:bg-hover disabled:opacity-50"
          >
            {testing && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
            {t('modal.testConnection')}
          </button>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setNewConnectionOpen(false)}
              className="rounded-lg px-3 py-1.5 text-xs text-fg-muted hover:text-fg"
            >
              {t('modal.cancel')}
            </button>
            <button
              type="button"
              onClick={() => void handleSave()}
              className="rounded-lg bg-brand px-4 py-1.5 text-xs font-semibold text-white shadow-brand hover:bg-brand-hover"
            >
              {t('modal.saveProfile')}
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
