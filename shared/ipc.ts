import type {
  AppLogEntry,
  AppPreferences,
  BrokerProfile,
  ConnectionStatus,
  ConnectionTestResult,
  KafkaAclEntry,
  KafkaBrokerInfo,
  KafkaClusterOverview,
  KafkaConfigEntry,
  KafkaConnectorSummary,
  KafkaConsumerGroupSummary,
  KafkaConsumerOffsetRow,
  KafkaMessageQuery,
  KafkaMessageRecord,
  KafkaOffsetResetRequest,
  KafkaProduceRequest,
  KafkaTopicSummary,
  NetworkDiagnosticResult,
  RabbitDlqGroup,
  RabbitDrainForecast,
  RabbitHealthFinding,
  RabbitMessageRecord,
  RabbitNodeOverview,
  RabbitQueueSummary,
  RabbitReplayRequest,
  RabbitReplayResult,
  RabbitSafePeekRequest,
  RabbitTopologyGraph,
  SchemaSubjectSummary,
  SchemaVersionDetail,
  StreamBatchEvent,
} from './types';

// ============================================================================
// MessageSmith — Contratos de IPC (Main <-> Preload <-> Renderer)
// ============================================================================

export const IPC_CHANNELS = {
  // App & Janela
  APP_GET_INFO: 'app:get-info',
  WINDOW_MINIMIZE: 'window:minimize',
  WINDOW_MAXIMIZE: 'window:maximize',
  WINDOW_CLOSE: 'window:close',

  // Conexões Multi-Broker & Preferências
  BROKER_LIST: 'broker:list',
  BROKER_SAVE: 'broker:save',
  BROKER_DELETE: 'broker:delete',
  BROKER_TEST: 'broker:test',
  BROKER_CONNECT: 'broker:connect',
  BROKER_DISCONNECT: 'broker:disconnect',
  PREFS_GET: 'prefs:get',
  PREFS_UPDATE: 'prefs:update',
  NET_DIAGNOSE: 'net:diagnose',
  LOGS_LIST: 'logs:list',

  // Módulo Kafka
  KAFKA_CLUSTER_OVERVIEW: 'kafka:cluster-overview',
  KAFKA_BROKERS_LIST: 'kafka:brokers-list',
  KAFKA_BROKER_CONFIGS_LIST: 'kafka:broker-configs-list',
  KAFKA_BROKER_CONFIG_ALTER: 'kafka:broker-config-alter',
  KAFKA_TOPICS_LIST: 'kafka:topics-list',
  KAFKA_TOPIC_CREATE: 'kafka:topic-create',
  KAFKA_TOPIC_DELETE: 'kafka:topic-delete',
  KAFKA_TOPIC_CLONE: 'kafka:topic-clone',
  KAFKA_TOPIC_CLEAR: 'kafka:topic-clear',
  KAFKA_TOPIC_RECREATE: 'kafka:topic-recreate',
  KAFKA_MESSAGES_QUERY: 'kafka:messages-query',
  KAFKA_MESSAGES_PRODUCE: 'kafka:messages-produce',
  KAFKA_CONSUMERS_LIST: 'kafka:consumers-list',
  KAFKA_CONSUMER_DELETE: 'kafka:consumer-delete',
  KAFKA_CONSUMER_OFFSETS: 'kafka:consumer-offsets',
  KAFKA_CONSUMER_RESET: 'kafka:consumer-reset',
  KAFKA_ACLS_LIST: 'kafka:acls-list',
  KAFKA_ACL_CREATE: 'kafka:acl-create',
  KAFKA_ACL_DELETE: 'kafka:acl-delete',
  KAFKA_SCHEMAS_LIST: 'kafka:schemas-list',
  KAFKA_SCHEMA_VERSION: 'kafka:schema-version',
  KAFKA_SCHEMA_REGISTER: 'kafka:schema-register',
  KAFKA_SCHEMA_DELETE: 'kafka:schema-delete',
  KAFKA_SCHEMA_SET_COMPAT: 'kafka:schema-set-compat',
  KAFKA_CONNECTORS_LIST: 'kafka:connectors-list',
  KAFKA_CONNECTOR_ACTION: 'kafka:connector-action',
  KAFKA_CONNECTOR_UPSERT: 'kafka:connector-upsert',
  KAFKA_KSQL_EXECUTE: 'kafka:ksql-execute',

  // Módulo RabbitMQ
  RABBIT_NODES_LIST: 'rabbit:nodes-list',
  RABBIT_QUEUES_LIST: 'rabbit:queues-list',
  RABBIT_QUEUE_CREATE: 'rabbit:queue-create',
  RABBIT_QUEUE_DELETE: 'rabbit:queue-delete',
  RABBIT_QUEUE_PURGE: 'rabbit:queue-purge',
  RABBIT_PUBLISH: 'rabbit:publish',
  RABBIT_SAFE_PEEK: 'rabbit:safe-peek',
  RABBIT_DLQ_GROUPS: 'rabbit:dlq-groups',
  RABBIT_REPLAY: 'rabbit:replay',
  RABBIT_TOPOLOGY_GET: 'rabbit:topology-get',
  RABBIT_EXCHANGE_CREATE: 'rabbit:exchange-create',
  RABBIT_BINDING_CREATE: 'rabbit:binding-create',
  RABBIT_HEALTH_REPORT: 'rabbit:health-report',
  RABBIT_DRAIN_FORECAST: 'rabbit:drain-forecast',

  // Streams Push (Main -> Renderer com Backpressure/Batching)
  STREAM_START: 'stream:start',
  STREAM_STOP: 'stream:stop',
  STREAM_BATCH_EVENT: 'stream:batch-event',
  BROKER_STATUS_EVENT: 'broker:status-event',
} as const;

export interface IpcResult<T> {
  ok: boolean;
  data?: T;
  error?: string;
}

export interface StreamStartPayload {
  streamId: string;
  brokerId: string;
  kind: 'kafka' | 'rabbitmq';
  target: string; // topic ou queue
  filterText?: string;
  maxEventsPerSecond?: number;
}

export interface BrokerStatusEvent {
  brokerId: string;
  status: ConnectionStatus;
  error?: string;
}

export interface MessageSmithApi {
  app: {
    getInfo: () => Promise<{ version: string; platform: NodeJS.Platform; portableMode: boolean; configDir: string }>;
    minimize: () => Promise<void>;
    maximize: () => Promise<void>;
    close: () => Promise<void>;
  };
  brokers: {
    list: () => Promise<BrokerProfile[]>;
    save: (profile: BrokerProfile, secrets?: { password?: string; passphrase?: string; oauthSecret?: string }) => Promise<IpcResult<BrokerProfile>>;
    delete: (brokerId: string) => Promise<IpcResult<void>>;
    test: (profile: BrokerProfile, secrets?: { password?: string }) => Promise<ConnectionTestResult>;
    connect: (brokerId: string) => Promise<IpcResult<ConnectionStatus>>;
    disconnect: (brokerId: string) => Promise<IpcResult<void>>;
    onStatusChange: (cb: (ev: BrokerStatusEvent) => void) => () => void;
  };
  prefs: {
    get: () => Promise<AppPreferences>;
    update: (patch: Partial<AppPreferences>) => Promise<AppPreferences>;
    diagnoseNetwork: (host: string, port: number, useTls: boolean) => Promise<NetworkDiagnosticResult>;
    listLogs: () => Promise<AppLogEntry[]>;
  };
  kafka: {
    getClusterOverview: (brokerId: string) => Promise<IpcResult<KafkaClusterOverview>>;
    listBrokers: (brokerId: string) => Promise<IpcResult<KafkaBrokerInfo[]>>;
    listBrokerConfigs: (brokerId: string, nodeId: number) => Promise<IpcResult<KafkaConfigEntry[]>>;
    alterBrokerConfig: (brokerId: string, nodeId: number, entry: Pick<KafkaConfigEntry, 'name' | 'value'>) => Promise<IpcResult<void>>;
    listTopics: (brokerId: string) => Promise<IpcResult<KafkaTopicSummary[]>>;
    createTopic: (brokerId: string, params: { name: string; partitions: number; replicationFactor: number; configs?: Record<string, string> }) => Promise<IpcResult<void>>;
    deleteTopic: (brokerId: string, topic: string) => Promise<IpcResult<void>>;
    cloneTopic: (brokerId: string, sourceTopic: string, targetTopic: string) => Promise<IpcResult<void>>;
    clearTopic: (brokerId: string, topic: string) => Promise<IpcResult<void>>;
    recreateTopic: (brokerId: string, topic: string) => Promise<IpcResult<void>>;
    queryMessages: (brokerId: string, query: KafkaMessageQuery) => Promise<IpcResult<KafkaMessageRecord[]>>;
    produceMessages: (brokerId: string, req: KafkaProduceRequest) => Promise<IpcResult<{ sentCount: number; durationMs: number }>>;
    listConsumers: (brokerId: string) => Promise<IpcResult<KafkaConsumerGroupSummary[]>>;
    deleteConsumerGroup: (brokerId: string, groupId: string) => Promise<IpcResult<void>>;
    getConsumerOffsets: (brokerId: string, groupId: string) => Promise<IpcResult<KafkaConsumerOffsetRow[]>>;
    resetConsumerOffsets: (brokerId: string, req: KafkaOffsetResetRequest) => Promise<IpcResult<void>>;
    listAcls: (brokerId: string) => Promise<IpcResult<KafkaAclEntry[]>>;
    createAcl: (brokerId: string, acl: KafkaAclEntry) => Promise<IpcResult<void>>;
    deleteAcl: (brokerId: string, acl: KafkaAclEntry) => Promise<IpcResult<void>>;
    listSchemas: (brokerId: string) => Promise<IpcResult<SchemaSubjectSummary[]>>;
    getSchemaVersion: (brokerId: string, subject: string, version: number | 'latest') => Promise<IpcResult<SchemaVersionDetail>>;
    registerSchema: (
      brokerId: string,
      params: { subject: string; schemaType: 'AVRO' | 'JSON' | 'PROTOBUF'; schema: string },
    ) => Promise<IpcResult<{ id: number }>>;
    deleteSchema: (brokerId: string, subject: string, permanent: boolean) => Promise<IpcResult<void>>;
    setSchemaCompatibility: (
      brokerId: string,
      subject: string,
      compatibility: SchemaSubjectSummary['compatibility'],
    ) => Promise<IpcResult<void>>;
    listConnectors: (brokerId: string) => Promise<IpcResult<KafkaConnectorSummary[]>>;
    connectorAction: (
      brokerId: string,
      params: {
        clusterId: string;
        name: string;
        action: 'pause' | 'resume' | 'restart' | 'restart_failed_tasks' | 'reset_offsets' | 'delete';
      },
    ) => Promise<IpcResult<void>>;
    upsertConnector: (
      brokerId: string,
      params: { clusterId: string; name: string; config: Record<string, string> },
    ) => Promise<IpcResult<void>>;
    executeKsql: (brokerId: string, statement: string) => Promise<IpcResult<{ columns: string[]; rows: unknown[] }>>;
  };
  rabbitmq: {
    listNodes: (brokerId: string) => Promise<IpcResult<RabbitNodeOverview[]>>;
    listQueues: (brokerId: string, vhost?: string) => Promise<IpcResult<RabbitQueueSummary[]>>;
    createQueue: (
      brokerId: string,
      params: { vhost: string; name: string; type: 'classic' | 'quorum' | 'stream'; durable: boolean; dlxExchange?: string },
    ) => Promise<IpcResult<void>>;
    deleteQueue: (brokerId: string, vhost: string, queue: string) => Promise<IpcResult<void>>;
    purgeQueue: (brokerId: string, vhost: string, queue: string) => Promise<IpcResult<void>>;
    publishMessage: (
      brokerId: string,
      params: {
        vhost: string;
        exchange: string;
        routingKey: string;
        payload: string;
        contentType?: string;
        headers?: Record<string, string>;
      },
    ) => Promise<IpcResult<void>>;
    safePeek: (brokerId: string, req: RabbitSafePeekRequest) => Promise<IpcResult<RabbitMessageRecord[]>>;
    getDlqGroups: (brokerId: string, vhost: string, queue: string) => Promise<IpcResult<RabbitDlqGroup[]>>;
    replayMessages: (brokerId: string, req: RabbitReplayRequest) => Promise<IpcResult<RabbitReplayResult>>;
    getTopology: (brokerId: string, vhost: string) => Promise<IpcResult<RabbitTopologyGraph>>;
    createExchange: (
      brokerId: string,
      params: { vhost: string; name: string; type: 'direct' | 'fanout' | 'topic' | 'headers'; durable: boolean },
    ) => Promise<IpcResult<void>>;
    createBinding: (
      brokerId: string,
      params: { vhost: string; source: string; destination: string; routingKey: string },
    ) => Promise<IpcResult<void>>;
    getHealthReport: (brokerId: string, vhost?: string) => Promise<IpcResult<RabbitHealthFinding[]>>;
    getDrainForecast: (brokerId: string, vhost?: string) => Promise<IpcResult<RabbitDrainForecast[]>>;
  };
  streams: {
    start: (payload: StreamStartPayload) => Promise<IpcResult<void>>;
    stop: (streamId: string) => Promise<IpcResult<void>>;
    onBatch: (cb: (batch: StreamBatchEvent) => void) => () => void;
  };
}
