// ============================================================================
// MessageSmith — Contratos de Domínio Unificados (Kafka & RabbitMQ)
// ============================================================================

export type BrokerKind = 'kafka' | 'rabbitmq';

export type EnvironmentTag = 'local' | 'dev' | 'staging' | 'prod' | 'custom';

export type ConnectionStatus = 'disconnected' | 'connecting' | 'connected' | 'error';

export type ThemeAccent = 'kafka' | 'rabbitmq';

// ----------------------------------------------------------------------------
// 1. Perfis de Conexão Multi-Broker (Credenciais protegidas via safeStorage)
// ----------------------------------------------------------------------------

export type KafkaSecurityProtocol = 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL';

export type KafkaSaslMechanism =
  | 'PLAIN'
  | 'SCRAM-SHA-256'
  | 'SCRAM-SHA-512'
  | 'GSSAPI'
  | 'OAUTHBEARER'
  | 'AWS_MSK_IAM';

export type CertificateFormat = 'PEM' | 'PKCS12' | 'JKS';

export interface TlsConfig {
  enabled: boolean;
  format: CertificateFormat;
  caPath?: string;
  certPath?: string;
  keyPath?: string;
  keystorePath?: string;
  truststorePath?: string;
  /** Referência opaca armazenada via Electron safeStorage */
  passphraseRef?: string;
  rejectUnauthorized: boolean;
}

export interface KafkaSaslConfig {
  mechanism: KafkaSaslMechanism;
  username?: string;
  /** Referência opaca no safeStorage */
  passwordRef?: string;
  oauthTokenEndpoint?: string;
  oauthClientId?: string;
  oauthClientSecretRef?: string;
  oauthScope?: string;
  awsRegion?: string;
  awsProfile?: string;
  kerberosServiceName?: string;
  kerberosPrincipal?: string;
}

export type SchemaRegistryProvider = 'confluent' | 'aws_glue' | 'tibco' | 'karapace';

export interface SchemaRegistryConfig {
  provider: SchemaRegistryProvider;
  url: string;
  username?: string;
  passwordRef?: string;
  tls?: TlsConfig;
  awsRegion?: string;
}

export interface KafkaConnectEndpoint {
  id: string;
  name: string;
  url: string;
  username?: string;
  passwordRef?: string;
}

export interface KsqlDbEndpoint {
  url: string;
  username?: string;
  passwordRef?: string;
}

export interface KafkaConnectionConfig {
  kind: 'kafka';
  bootstrapServers: string[];
  clientId: string;
  securityProtocol: KafkaSecurityProtocol;
  sasl?: KafkaSaslConfig;
  tls?: TlsConfig;
  schemaRegistry?: SchemaRegistryConfig;
  connectEndpoints?: KafkaConnectEndpoint[];
  ksqlDb?: KsqlDbEndpoint;
  requestTimeoutMs: number;
  connectionTimeoutMs: number;
}

export interface RabbitConnectionConfig {
  kind: 'rabbitmq';
  amqpUrl: string;
  managementUrl: string;
  vhost: string;
  username: string;
  passwordRef?: string;
  tls?: TlsConfig;
  useAmqps: boolean;
  heartbeatSec: number;
  requestTimeoutMs: number;
}

export interface BrokerProfile {
  id: string;
  name: string;
  kind: BrokerKind;
  environment: EnvironmentTag;
  colorTag?: string;
  readOnlyMode?: boolean;
  config: KafkaConnectionConfig | RabbitConnectionConfig;
  createdAt: string;
  updatedAt: string;
  lastConnectedAt?: string;
}

export interface ConnectionTestResult {
  ok: boolean;
  latencyMs: number;
  brokerVersion?: string;
  clusterName?: string;
  error?: string;
  diagnostics: Array<{
    step: string;
    ok: boolean;
    detail: string;
    durationMs: number;
  }>;
}

// ----------------------------------------------------------------------------
// 2. Módulo Kafka — Mandatório (KafkIO) + Complementares (Kafka UI / AKHQ)
// ----------------------------------------------------------------------------

export interface KafkaClusterOverview {
  clusterId: string;
  controllerId: number;
  brokerCount: number;
  topicCount: number;
  partitionCount: number;
  replicaCount: number;
  underReplicatedPartitions: number;
  offlinePartitions: number;
  enabledFeatures: Array<{ name: string; minVersion: number; maxVersion: number }>;
}

export interface KafkaBrokerInfo {
  nodeId: number;
  host: string;
  port: number;
  rack?: string;
  isController: boolean;
  status: 'online' | 'degraded' | 'offline';
  segmentCount: number;
  totalSizeBytes: number;
  inSyncReplicas: number;
  outOfSyncReplicas: number;
  logDirs: Array<{
    path: string;
    error?: string;
    totalBytes: number;
    usableBytes: number;
  }>;
}

export interface KafkaConfigEntry {
  name: string;
  value: string | null;
  defaultValue?: string;
  source: 'DYNAMIC_BROKER_CONFIG' | 'DEFAULT_CONFIG' | 'STATIC_BROKER_CONFIG' | 'TOPIC_CONFIG';
  isSensitive: boolean;
  isReadOnly: boolean;
  documentation?: string;
}

export interface KafkaTopicSummary {
  name: string;
  isInternal: boolean;
  partitionCount: number;
  replicationFactor: number;
  underReplicatedCount: number;
  messageCountEstimate: number;
  sizeBytes: number;
  cleanupPolicy: string;
  retentionMs: number;
  isFavorite?: boolean;
}

export interface KafkaPartitionInfo {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
  lowWatermark: string;
  highWatermark: string;
  messageCount: number;
}

export type KafkaSerializerType =
  | 'string'
  | 'json'
  | 'xml'
  | 'int32'
  | 'int64'
  | 'uint32'
  | 'uint64'
  | 'float64'
  | 'bytes_hex'
  | 'avro'
  | 'protobuf'
  | 'json_schema'
  | 'aws_glue'
  | 'smile';

export interface KafkaMessageRecord {
  id: string;
  topic: string;
  partition: number;
  offset: string;
  timestamp: number;
  key: string | null;
  value: string | null;
  rawSizeBytes: number;
  headers: Record<string, string | null>;
  schemaId?: number;
  formatHint?: 'json' | 'xml' | 'text' | 'hex' | 'null';
  maskedFields?: string[];
}

export interface KafkaMessageQuery {
  topic: string;
  partitions?: number[];
  mode: 'earliest' | 'latest' | 'offset' | 'timestamp';
  offset?: string;
  fromTimestamp?: number;
  toTimestamp?: number;
  textFilter?: string;
  keyDeserializer: KafkaSerializerType;
  valueDeserializer: KafkaSerializerType;
  pageSize: number;
  trimPayloadAtBytes?: number;
  applyDataMasking?: boolean;
}

export interface KafkaProduceRequest {
  topic: string;
  partition?: number; // undefined = particionador automático
  key: string | null; // null real distinto de ""
  value: string | null;
  headers: Array<{ key: string; value: string | null }>;
  keySerializer: KafkaSerializerType;
  valueSerializer: KafkaSerializerType;
  batchCount?: number; // até 500.000 mensagens com tokens dinâmicos ({{uuid}}, {{counter}}, {{now}}, {{int:1:100}})
  enableDynamicTokens?: boolean;
}

export interface KafkaConsumerGroupSummary {
  groupId: string;
  state: 'Stable' | 'PreparingRebalance' | 'CompletingRebalance' | 'Empty' | 'Dead' | 'Unknown';
  protocolType: string;
  coordinatorId: number;
  memberCount: number;
  topics: string[];
  totalLag: number;
}

export interface KafkaConsumerOffsetRow {
  topic: string;
  partition: number;
  currentOffset: string;
  logEndOffset: string;
  lag: number;
  memberId?: string;
  clientId?: string;
  host?: string;
}

export type KafkaOffsetResetStrategy = 'earliest' | 'latest' | 'timestamp' | 'offset';

export interface KafkaOffsetResetRequest {
  groupId: string;
  topic: string;
  partitions: number[]; // vazio = todas
  strategy: KafkaOffsetResetStrategy;
  targetOffset?: string;
  targetTimestamp?: number;
}

export interface KafkaAclEntry {
  resourceType: 'TOPIC' | 'GROUP' | 'CLUSTER' | 'TRANSACTIONAL_ID' | 'DELEGATION_TOKEN';
  resourceName: string;
  patternType: 'LITERAL' | 'PREFIXED' | 'MATCH';
  principal: string;
  host: string;
  operation: 'ALL' | 'READ' | 'WRITE' | 'CREATE' | 'DELETE' | 'ALTER' | 'DESCRIBE' | 'CLUSTER_ACTION' | 'DESCRIBE_CONFIGS' | 'ALTER_CONFIGS' | 'IDEMPOTENT_WRITE';
  permissionType: 'ALLOW' | 'DENY';
}

export interface SchemaSubjectSummary {
  subject: string;
  latestVersion: number;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  compatibility: 'BACKWARD' | 'BACKWARD_TRANSITIVE' | 'FORWARD' | 'FORWARD_TRANSITIVE' | 'FULL' | 'FULL_TRANSITIVE' | 'NONE';
  provider: SchemaRegistryProvider;
}

export interface SchemaVersionDetail {
  subject: string;
  version: number;
  id: number;
  schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  schema: string;
}

export interface KafkaConnectorSummary {
  clusterId: string;
  name: string;
  type: 'source' | 'sink';
  connectorClass: string;
  state: 'RUNNING' | 'PAUSED' | 'STOPPED' | 'FAILED' | 'UNASSIGNED';
  tasksRunning: number;
  tasksFailed: number;
  tasksTotal: number;
  workerId?: string;
}

export interface DataMaskingRule {
  id: string;
  name: string;
  fieldPaths: string[]; // ex.: ["$.cpf", "$.password", "$.creditCard"]
  strategy: 'redact' | 'hash_sha256' | 'partial_mask';
  enabled: boolean;
}

// ----------------------------------------------------------------------------
// 3. Módulo RabbitMQ — Debugging Seguro, Replay, Live Spy & Drain Forecast
// ----------------------------------------------------------------------------

export interface RabbitNodeOverview {
  name: string;
  running: boolean;
  erlangVersion: string;
  rabbitVersion: string;
  memUsedBytes: number;
  memLimitBytes: number;
  memAlarm: boolean;
  diskFreeBytes: number;
  diskFreeLimitBytes: number;
  diskAlarm: boolean;
  fdUsed: number;
  fdTotal: number;
  uptimeMs: number;
}

export type RabbitQueueType = 'classic' | 'quorum' | 'stream';

export interface RabbitQueueSummary {
  name: string;
  vhost: string;
  type: RabbitQueueType;
  state: 'running' | 'idle' | 'flow' | 'down';
  durable: boolean;
  autoDelete: boolean;
  consumers: number;
  messagesReady: number;
  messagesUnacked: number;
  messagesTotal: number;
  publishRatePerSec: number;
  deliverAckRatePerSec: number;
  dlxExchange?: string;
  dlxRoutingKey?: string;
  memoryBytes: number;
}

export interface RabbitDeathHeader {
  queue: string;
  reason: 'rejected' | 'expired' | 'maxlen' | 'delivery_limit' | string;
  count: number;
  exchange: string;
  routingKeys: string[];
  time?: number;
}

export interface RabbitMessageRecord {
  id: string;
  queue: string;
  vhost: string;
  exchange: string;
  routingKey: string;
  deliveryTag?: number;
  streamOffset?: string;
  redelivered: boolean;
  payload: string;
  payloadEncoding: 'string' | 'base64';
  sizeBytes: number;
  contentType?: string;
  messageId?: string;
  correlationId?: string;
  timestamp?: number;
  headers: Record<string, unknown>;
  deaths?: RabbitDeathHeader[];
}

export interface RabbitSafePeekRequest {
  vhost: string;
  queue: string;
  count: number;
  streamOffset?: string;
  /** Safe peek usa ackMode='ack_requeue_true' (classic/quorum) ou offset read (stream) sem perda */
  requeueMode: 'ack_requeue_true' | 'stream_offset';
  filter?: {
    text?: string;
    jsonPath?: string;
    regex?: string;
    routingKey?: string;
    headerKey?: string;
  };
}

export interface RabbitDlqGroup {
  groupKey: string;
  reason: string;
  originQueue: string;
  routingKey: string;
  exceptionHint?: string;
  totalDeaths: number;
  messageCount: number;
  sampleMessageIds: string[];
}

export interface RabbitReplayRequest {
  sourceVhost: string;
  sourceQueue: string;
  targetExchange: string;
  targetRoutingKey: string;
  messageIds: string[];
  /** Controle de taxa (mensagens por segundo) para proteger consumidores */
  throttleRatePerSec: number;
  dryRun: boolean;
  stripDeathHeaders: boolean;
}

export interface RabbitReplayResult {
  dryRun: boolean;
  attempted: number;
  published: number;
  failed: number;
  durationMs: number;
  errors: Array<{ messageId: string; error: string }>;
}

export interface RabbitTopologyGraph {
  vhost: string;
  exchanges: Array<{
    name: string;
    type: 'direct' | 'fanout' | 'topic' | 'headers';
    durable: boolean;
    internal: boolean;
    alternateExchange?: string;
  }>;
  queues: Array<{
    name: string;
    type: RabbitQueueType;
    messagesTotal: number;
    consumers: number;
    dlxExchange?: string;
  }>;
  bindings: Array<{
    source: string;
    destination: string;
    destinationType: 'queue' | 'exchange';
    routingKey: string;
    arguments: Record<string, unknown>;
  }>;
}

export type HealthSeverity = 'critical' | 'warning' | 'info';

export interface RabbitHealthFinding {
  id: string;
  severity: HealthSeverity;
  targetType: 'queue' | 'node' | 'vhost';
  targetName: string;
  code:
    | 'NO_CONSUMERS'
    | 'BACKLOG_GROWING'
    | 'DLQ_ACCUMULATION'
    | 'HIGH_UNACKED'
    | 'MEMORY_ALARM'
    | 'DISK_ALARM';
  title: string;
  detail: string;
  metricValue?: string;
}

export interface RabbitDrainForecast {
  queue: string;
  messagesReady: number;
  publishRatePerSec: number;
  consumeRatePerSec: number;
  netDrainRatePerSec: number; // positivo = drenando, <= 0 = crescendo/estagnado
  estimatedSecondsToDrain: number | null;
  status: 'draining' | 'growing' | 'stalled' | 'empty';
}

// ----------------------------------------------------------------------------
// 4. Utilitários Desktop, Rede, Logs e Streaming
// ----------------------------------------------------------------------------

export interface NetworkDiagnosticResult {
  host: string;
  port: number;
  reachable: boolean;
  dnsResolvedIp?: string;
  tcpLatencyMs?: number;
  tlsHandshakeOk?: boolean;
  tlsProtocol?: string;
  tlsIssuer?: string;
  error?: string;
}

export interface AppPreferences {
  portableMode: boolean;
  globalRequestTimeoutMs: number;
  proxyUrl?: string;
  customTrustCaPaths: string[];
  soundAlertOnStreamMatch: boolean;
  defaultStreamPageSize: number;
  dataMaskingRules: DataMaskingRule[];
}

export interface AppLogEntry {
  id: string;
  timestamp: string;
  level: 'info' | 'warn' | 'error';
  category: 'health' | 'event' | 'ipc' | 'security';
  brokerId?: string;
  message: string;
  detail?: string;
}

export interface StreamBatchEvent {
  streamId: string;
  brokerId: string;
  kind: BrokerKind;
  droppedCount: number;
  records: Array<KafkaMessageRecord | RabbitMessageRecord>;
}
