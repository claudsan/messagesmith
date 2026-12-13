import { app, BrowserWindow, ipcMain } from 'electron';
import path from 'node:path';
import { IPC_CHANNELS, type IpcResult, type StreamStartPayload } from '../shared/ipc';
import type {
  BrokerProfile,
  ConnectionStatus,
  KafkaAclEntry,
  KafkaConfigEntry,
  KafkaMessageQuery,
  KafkaOffsetResetRequest,
  KafkaProduceRequest,
  RabbitReplayRequest,
  RabbitSafePeekRequest,
} from '../shared/types';
import { ConnectionStore } from './services/connectionStore';
import { StreamManager } from './services/streamManager';
import { KafkaService } from './services/kafkaService';
import { RabbitService } from './services/rabbitService';
import { SchemaRegistryService } from './services/schemaRegistryService';
import { KafkaConnectService } from './services/kafkaConnectService';
import { KsqlDbService } from './services/ksqlDbService';
import { LocalAutomationServer } from './services/localAutomationServer';
import { diagnoseTcpEndpoint, testBrokerProfileConnection } from './services/networkDiagnostics';

let mainWindow: BrowserWindow | null = null;
let store: ConnectionStore;
let streamManager: StreamManager;
let kafkaService: KafkaService;
let rabbitService: RabbitService;
let schemaRegistryService: SchemaRegistryService;
let kafkaConnectService: KafkaConnectService;
let ksqlDbService: KsqlDbService;
let localAutomationServer: LocalAutomationServer;
const activeConnections = new Map<string, ConnectionStatus>();

function createMainWindow(): void {
  mainWindow = new BrowserWindow({
    width: 1440,
    height: 900,
    minWidth: 1100,
    minHeight: 700,
    frame: false,
    backgroundColor: '#050507',
    icon: path.join(__dirname, '../../build/icon.png'),
    webPreferences: {
      preload: path.join(__dirname, 'preload.js'),
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: false,
    },
  });

  if (process.env.NODE_ENV === 'development') {
    void mainWindow.loadURL('http://localhost:5173');
  } else {
    void mainWindow.loadFile(path.join(__dirname, '../../dist/index.html'));
  }

  mainWindow.on('closed', () => {
    mainWindow = null;
    streamManager.stopAll();
  });
}

function emitBrokerStatus(brokerId: string, status: ConnectionStatus, error?: string): void {
  activeConnections.set(brokerId, status);
  if (mainWindow && !mainWindow.isDestroyed()) {
    mainWindow.webContents.send(IPC_CHANNELS.BROKER_STATUS_EVENT, { brokerId, status, error });
  }
}

async function wrapIpc<T>(fn: () => Promise<T>): Promise<IpcResult<T>> {
  try {
    const data = await fn();
    return { ok: true, data };
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : String(err) };
  }
}

function registerIpcHandlers(): void {
  // App & Janela
  ipcMain.handle(IPC_CHANNELS.APP_GET_INFO, () => ({
    version: app.getVersion(),
    platform: process.platform,
    portableMode: store.isPortable(),
    configDir: store.getConfigDir(),
  }));
  ipcMain.handle(IPC_CHANNELS.WINDOW_MINIMIZE, () => mainWindow?.minimize());
  ipcMain.handle(IPC_CHANNELS.WINDOW_MAXIMIZE, () => {
    if (!mainWindow) return;
    if (mainWindow.isMaximized()) mainWindow.unmaximize();
    else mainWindow.maximize();
  });
  ipcMain.handle(IPC_CHANNELS.WINDOW_CLOSE, () => mainWindow?.close());

  // Multi-Broker & Preferências
  ipcMain.handle(IPC_CHANNELS.BROKER_LIST, () => store.listBrokers());
  ipcMain.handle(
    IPC_CHANNELS.BROKER_SAVE,
    (_ev, profile: BrokerProfile, secrets?: { password?: string; passphrase?: string; oauthSecret?: string }) =>
      wrapIpc(async () => store.saveBroker(profile, secrets)),
  );
  ipcMain.handle(IPC_CHANNELS.BROKER_DELETE, (_ev, brokerId: string) =>
    wrapIpc(async () => {
      await kafkaService.disconnect(brokerId);
      store.deleteBroker(brokerId);
      activeConnections.delete(brokerId);
    }),
  );
  ipcMain.handle(IPC_CHANNELS.BROKER_TEST, (_ev, profile: BrokerProfile) => testBrokerProfileConnection(profile));

  ipcMain.handle(IPC_CHANNELS.BROKER_CONNECT, async (_ev, brokerId: string): Promise<IpcResult<ConnectionStatus>> => {
    const profile = store.getBroker(brokerId);
    if (!profile) return { ok: false, error: 'Perfil de broker não encontrado.' };

    emitBrokerStatus(brokerId, 'connecting');
    const result = await testBrokerProfileConnection(profile);
    if (result.ok) {
      emitBrokerStatus(brokerId, 'connected');
      store.appendLog('info', 'health', `Conectado a ${profile.name}`, brokerId);
      return { ok: true, data: 'connected' };
    }

    emitBrokerStatus(brokerId, 'error', result.error);
    store.appendLog('error', 'health', `Falha ao conectar em ${profile.name}`, brokerId, result.error);
    return { ok: false, error: result.error };
  });

  ipcMain.handle(IPC_CHANNELS.BROKER_DISCONNECT, (_ev, brokerId: string) =>
    wrapIpc(async () => {
      await kafkaService.disconnect(brokerId);
      emitBrokerStatus(brokerId, 'disconnected');
    }),
  );

  ipcMain.handle(IPC_CHANNELS.PREFS_GET, () => store.getPreferences());
  ipcMain.handle(IPC_CHANNELS.PREFS_UPDATE, (_ev, patch) => store.updatePreferences(patch));
  ipcMain.handle(IPC_CHANNELS.NET_DIAGNOSE, (_ev, host: string, port: number, useTls: boolean) =>
    diagnoseTcpEndpoint(host, port, useTls, store.getPreferences().globalRequestTimeoutMs),
  );
  ipcMain.handle(IPC_CHANNELS.LOGS_LIST, () => store.listLogs());

  // Streams com Backpressure
  ipcMain.handle(IPC_CHANNELS.STREAM_START, (_ev, payload: StreamStartPayload) =>
    wrapIpc(async () => {
      if (payload.kind === 'kafka') {
        await kafkaService.startTopicStream(payload.streamId, payload.brokerId, payload.target, payload.filterText);
      } else {
        const profile = store.getBroker(payload.brokerId);
        const vhost = profile?.config.kind === 'rabbitmq' ? profile.config.vhost : '/';
        rabbitService.startLiveSpy(payload.streamId, payload.brokerId, vhost, payload.target, payload.filterText);
      }
    }),
  );
  ipcMain.handle(IPC_CHANNELS.STREAM_STOP, (_ev, streamId: string) =>
    wrapIpc(async () => {
      await kafkaService.stopStream(streamId);
      rabbitService.stopLiveSpy(streamId);
    }),
  );

  // Módulo Kafka (MVP Operacional)
  ipcMain.handle(IPC_CHANNELS.KAFKA_CLUSTER_OVERVIEW, (_ev, brokerId: string) =>
    wrapIpc(() => kafkaService.getClusterOverview(brokerId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_BROKERS_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => kafkaService.listBrokers(brokerId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_BROKER_CONFIGS_LIST, (_ev, brokerId: string, nodeId: number) =>
    wrapIpc(() => kafkaService.listBrokerConfigs(brokerId, nodeId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_TOPICS_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => kafkaService.listTopics(brokerId)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_TOPIC_CREATE,
    (_ev, brokerId: string, params: { name: string; partitions: number; replicationFactor: number; configs?: Record<string, string> }) =>
      wrapIpc(() => kafkaService.createTopic(brokerId, params)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_TOPIC_DELETE, (_ev, brokerId: string, topic: string) =>
    wrapIpc(() => kafkaService.deleteTopic(brokerId, topic)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_TOPIC_CLONE, (_ev, brokerId: string, sourceTopic: string, targetTopic: string) =>
    wrapIpc(() => kafkaService.cloneTopic(brokerId, sourceTopic, targetTopic)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_TOPIC_CLEAR, (_ev, brokerId: string, topic: string) =>
    wrapIpc(() => kafkaService.clearTopic(brokerId, topic)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_TOPIC_RECREATE, (_ev, brokerId: string, topic: string) =>
    wrapIpc(() => kafkaService.recreateTopic(brokerId, topic)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_MESSAGES_QUERY, (_ev, brokerId: string, query: KafkaMessageQuery) =>
    wrapIpc(() => kafkaService.queryMessages(brokerId, query)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_MESSAGES_PRODUCE, (_ev, brokerId: string, req: KafkaProduceRequest) =>
    wrapIpc(() => kafkaService.produceMessages(brokerId, req)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_CONSUMERS_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => kafkaService.listConsumers(brokerId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_CONSUMER_DELETE, (_ev, brokerId: string, groupId: string) =>
    wrapIpc(() => kafkaService.deleteConsumerGroup(brokerId, groupId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_CONSUMER_OFFSETS, (_ev, brokerId: string, groupId: string) =>
    wrapIpc(() => kafkaService.getConsumerOffsets(brokerId, groupId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_CONSUMER_RESET, (_ev, brokerId: string, req: KafkaOffsetResetRequest) =>
    wrapIpc(() => kafkaService.resetConsumerOffsets(brokerId, req)),
  );

  // Fase v1 Kafka (Broker Configs, ACLs, Schemas, Connect) + v2 (ksqlDB)
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_BROKER_CONFIG_ALTER,
    (_ev, brokerId: string, nodeId: number, entry: Pick<KafkaConfigEntry, 'name' | 'value'>) =>
      wrapIpc(() => kafkaService.alterBrokerConfig(brokerId, nodeId, entry)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_ACLS_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => kafkaService.listAcls(brokerId)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_ACL_CREATE, (_ev, brokerId: string, acl: KafkaAclEntry) =>
    wrapIpc(() => kafkaService.createAcl(brokerId, acl)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_ACL_DELETE, (_ev, brokerId: string, acl: KafkaAclEntry) =>
    wrapIpc(() => kafkaService.deleteAcl(brokerId, acl)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_SCHEMAS_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => schemaRegistryService.listSubjects(brokerId)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_SCHEMA_VERSION,
    (_ev, brokerId: string, subject: string, version: number | 'latest') =>
      wrapIpc(() => schemaRegistryService.getSchemaVersion(brokerId, subject, version)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_SCHEMA_REGISTER,
    (_ev, brokerId: string, params: { subject: string; schemaType: 'AVRO' | 'JSON' | 'PROTOBUF'; schema: string }) =>
      wrapIpc(() => schemaRegistryService.registerSchema(brokerId, params)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_SCHEMA_DELETE,
    (_ev, brokerId: string, subject: string, permanent: boolean) =>
      wrapIpc(() => schemaRegistryService.deleteSubject(brokerId, subject, permanent)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_SCHEMA_SET_COMPAT,
    (_ev, brokerId: string, subject: string, compatibility: 'BACKWARD' | 'BACKWARD_TRANSITIVE' | 'FORWARD' | 'FORWARD_TRANSITIVE' | 'FULL' | 'FULL_TRANSITIVE' | 'NONE') =>
      wrapIpc(() => schemaRegistryService.setCompatibility(brokerId, subject, compatibility)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_CONNECTORS_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => kafkaConnectService.listConnectors(brokerId)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_CONNECTOR_ACTION,
    (
      _ev,
      brokerId: string,
      params: {
        clusterId: string;
        name: string;
        action: 'pause' | 'resume' | 'restart' | 'restart_failed_tasks' | 'reset_offsets' | 'delete';
      },
    ) => wrapIpc(() => kafkaConnectService.performAction(brokerId, params)),
  );
  ipcMain.handle(
    IPC_CHANNELS.KAFKA_CONNECTOR_UPSERT,
    (_ev, brokerId: string, params: { clusterId: string; name: string; config: Record<string, string> }) =>
      wrapIpc(() => kafkaConnectService.upsertConnector(brokerId, params)),
  );
  ipcMain.handle(IPC_CHANNELS.KAFKA_KSQL_EXECUTE, (_ev, brokerId: string, statement: string) =>
    wrapIpc(() => ksqlDbService.execute(brokerId, statement)),
  );

  // Módulo RabbitMQ (MVP Operacional)
  ipcMain.handle(IPC_CHANNELS.RABBIT_NODES_LIST, (_ev, brokerId: string) =>
    wrapIpc(() => rabbitService.listNodes(brokerId)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_QUEUES_LIST, (_ev, brokerId: string, vhost?: string) =>
    wrapIpc(() => rabbitService.listQueues(brokerId, vhost)),
  );
  ipcMain.handle(
    IPC_CHANNELS.RABBIT_QUEUE_CREATE,
    (
      _ev,
      brokerId: string,
      params: { vhost: string; name: string; type: 'classic' | 'quorum' | 'stream'; durable: boolean; dlxExchange?: string },
    ) => wrapIpc(() => rabbitService.createQueue(brokerId, params)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_QUEUE_DELETE, (_ev, brokerId: string, vhost: string, queue: string) =>
    wrapIpc(() => rabbitService.deleteQueue(brokerId, vhost, queue)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_QUEUE_PURGE, (_ev, brokerId: string, vhost: string, queue: string) =>
    wrapIpc(() => rabbitService.purgeQueue(brokerId, vhost, queue)),
  );
  ipcMain.handle(
    IPC_CHANNELS.RABBIT_PUBLISH,
    (
      _ev,
      brokerId: string,
      params: {
        vhost: string;
        exchange: string;
        routingKey: string;
        payload: string;
        contentType?: string;
        headers?: Record<string, string>;
      },
    ) => wrapIpc(() => rabbitService.publishMessage(brokerId, params)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_SAFE_PEEK, (_ev, brokerId: string, req: RabbitSafePeekRequest) =>
    wrapIpc(() => rabbitService.safePeek(brokerId, req)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_DLQ_GROUPS, (_ev, brokerId: string, vhost: string, queue: string) =>
    wrapIpc(() => rabbitService.getDlqGroups(brokerId, vhost, queue)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_REPLAY, (_ev, brokerId: string, req: RabbitReplayRequest) =>
    wrapIpc(() => rabbitService.replayMessages(brokerId, req)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_TOPOLOGY_GET, (_ev, brokerId: string, vhost: string) =>
    wrapIpc(() => rabbitService.getTopology(brokerId, vhost)),
  );
  ipcMain.handle(
    IPC_CHANNELS.RABBIT_EXCHANGE_CREATE,
    (
      _ev,
      brokerId: string,
      params: { vhost: string; name: string; type: 'direct' | 'fanout' | 'topic' | 'headers'; durable: boolean },
    ) => wrapIpc(() => rabbitService.createExchange(brokerId, params)),
  );
  ipcMain.handle(
    IPC_CHANNELS.RABBIT_BINDING_CREATE,
    (_ev, brokerId: string, params: { vhost: string; source: string; destination: string; routingKey: string }) =>
      wrapIpc(() => rabbitService.createBinding(brokerId, params)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_HEALTH_REPORT, (_ev, brokerId: string, vhost?: string) =>
    wrapIpc(() => rabbitService.getHealthReport(brokerId, vhost)),
  );
  ipcMain.handle(IPC_CHANNELS.RABBIT_DRAIN_FORECAST, (_ev, brokerId: string, vhost?: string) =>
    wrapIpc(() => rabbitService.getDrainForecast(brokerId, vhost)),
  );
}

app.whenReady().then(() => {
  store = new ConnectionStore();
  streamManager = new StreamManager(() => mainWindow);
  kafkaService = new KafkaService(store, streamManager);
  rabbitService = new RabbitService(store, streamManager);
  schemaRegistryService = new SchemaRegistryService(store);
  kafkaConnectService = new KafkaConnectService(store);
  ksqlDbService = new KsqlDbService(store);
  localAutomationServer = new LocalAutomationServer(store, kafkaService, rabbitService);
  localAutomationServer.start();
  registerIpcHandlers();
  createMainWindow();

  app.on('activate', () => {
    if (BrowserWindow.getAllWindows().length === 0) createMainWindow();
  });
});

app.on('window-all-closed', () => {
  localAutomationServer?.stop();
  if (process.platform !== 'darwin') app.quit();
});
