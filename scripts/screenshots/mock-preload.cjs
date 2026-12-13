/**
 * MessageSmith — Mock preload usado APENAS para gerar screenshots da landing page.
 * Expõe um `window.messagesmith` com dados de demonstração realistas, sem
 * depender de um Kafka/RabbitMQ real em execução.
 */
const now = Date.now();
const iso = new Date(now - 86_400_000).toISOString();

const ok = (data) => Promise.resolve({ ok: true, data });

// ---------------------------------------------------------------------------
// Perfis
// ---------------------------------------------------------------------------
const kafkaCfg = (servers) => ({
  kind: 'kafka',
  bootstrapServers: servers,
  clientId: 'messagesmith',
  securityProtocol: 'PLAINTEXT',
  schemaRegistry: { provider: 'confluent', url: 'http://localhost:8081' },
  requestTimeoutMs: 10000,
  connectionTimeoutMs: 5000,
});

const brokers = [
  { id: 'kafka-local', name: 'Local Kafka (Docker)', kind: 'kafka', environment: 'local', config: kafkaCfg(['localhost:9092']), createdAt: iso, updatedAt: iso },
  { id: 'kafka-staging', name: 'Payments Staging', kind: 'kafka', environment: 'staging', config: kafkaCfg(['kafka-stg-1:9093', 'kafka-stg-2:9093']), createdAt: iso, updatedAt: iso },
  {
    id: 'rabbit-local', name: 'Local RabbitMQ', kind: 'rabbitmq', environment: 'local',
    config: { kind: 'rabbitmq', amqpUrl: 'amqp://localhost:5672', managementUrl: 'http://localhost:15672', vhost: '/', username: 'guest', useAmqps: false, heartbeatSec: 30, requestTimeoutMs: 10000 },
    createdAt: iso, updatedAt: iso,
  },
  {
    id: 'rabbit-dev', name: 'Orders Dev', kind: 'rabbitmq', environment: 'dev',
    config: { kind: 'rabbitmq', amqpUrl: 'amqp://rabbit-dev:5672', managementUrl: 'http://rabbit-dev:15672', vhost: 'orders', username: 'dev', useAmqps: false, heartbeatSec: 30, requestTimeoutMs: 10000 },
    createdAt: iso, updatedAt: iso,
  },
];

// ---------------------------------------------------------------------------
// Kafka
// ---------------------------------------------------------------------------
const topics = [
  { name: 'orders.created', isInternal: false, partitionCount: 12, replicationFactor: 3, underReplicatedCount: 0, messageCountEstimate: 184_220, sizeBytes: 98_000_000, cleanupPolicy: 'delete', retentionMs: 604800000, isFavorite: true },
  { name: 'orders.created.dlq', isInternal: false, partitionCount: 3, replicationFactor: 3, underReplicatedCount: 0, messageCountEstimate: 42, sizeBytes: 64_000, cleanupPolicy: 'delete', retentionMs: 604800000 },
  { name: 'payments.authorized', isInternal: false, partitionCount: 6, replicationFactor: 3, underReplicatedCount: 0, messageCountEstimate: 92_510, sizeBytes: 41_000_000, cleanupPolicy: 'delete', retentionMs: 604800000, isFavorite: true },
  { name: 'customers.snapshot', isInternal: false, partitionCount: 6, replicationFactor: 3, underReplicatedCount: 1, messageCountEstimate: 12_877, sizeBytes: 9_400_000, cleanupPolicy: 'compact', retentionMs: -1 },
  { name: 'inventory.reserved', isInternal: false, partitionCount: 6, replicationFactor: 3, underReplicatedCount: 0, messageCountEstimate: 55_103, sizeBytes: 21_000_000, cleanupPolicy: 'delete', retentionMs: 259200000 },
  { name: 'notifications.email', isInternal: false, partitionCount: 3, replicationFactor: 3, underReplicatedCount: 0, messageCountEstimate: 7_812, sizeBytes: 3_100_000, cleanupPolicy: 'delete', retentionMs: 86400000 },
  { name: '__consumer_offsets', isInternal: true, partitionCount: 50, replicationFactor: 3, underReplicatedCount: 0, messageCountEstimate: 3_402, sizeBytes: 1_200_000, cleanupPolicy: 'compact', retentionMs: -1 },
];

const methods = ['pix', 'credit_card', 'boleto', 'debit_card'];
const names = ['Ana Souza', 'Bruno Lima', 'Carla Mendes', 'Diego Rocha', 'Elisa Prado', 'Felipe Nunes', 'Gabriela Reis', 'Hugo Martins'];
function kafkaMessages(topic) {
  const out = [];
  for (let i = 0; i < 50; i++) {
    const partition = i % 12;
    const value = {
      event: 'order.created',
      order_id: `ord_${984120 + i}`,
      amount: Number((49.9 + i * 13.37).toFixed(2)),
      currency: 'BRL',
      payment_method: methods[i % methods.length],
      customer: { name: names[i % names.length], email: `${names[i % names.length].split(' ')[0].toLowerCase()}@shop.local` },
      items: 1 + (i % 4),
      ts: new Date(now - i * 7_300).toISOString(),
    };
    const json = JSON.stringify(value);
    out.push({
      id: `${topic}-${partition}-${357945 - i}`,
      topic,
      partition,
      offset: String(357945 - i),
      timestamp: now - i * 7_300,
      key: `ord_${984120 + i}`,
      value: json,
      rawSizeBytes: json.length + 14,
      headers: { 'content-type': 'application/json', 'x-trace-id': `trc-${(0xa1b2c3 + i * 97).toString(16)}`, source: 'checkout-api' },
      formatHint: 'json',
    });
  }
  return out;
}

const kafka = {
  getClusterOverview: () => ok({
    clusterId: 'MkU3OEVBNTcwNTJENDM2Qk', controllerId: 1, brokerCount: 3, topicCount: topics.length,
    partitionCount: 86, replicaCount: 258, underReplicatedPartitions: 1, offlinePartitions: 0,
    enabledFeatures: [
      { name: 'metadata.version', minVersion: 1, maxVersion: 19 },
      { name: 'kraft.version', minVersion: 0, maxVersion: 1 },
      { name: 'group.version', minVersion: 0, maxVersion: 1 },
      { name: 'transaction.version', minVersion: 0, maxVersion: 2 },
    ],
  }),
  listBrokers: () => ok([1, 2, 3].map((n) => ({
    nodeId: n, host: `kafka-${n}.local`, port: 9092, rack: `rack-${String.fromCharCode(96 + n)}`, isController: n === 1,
    status: n === 3 ? 'degraded' : 'online', segmentCount: 412 + n * 37, totalSizeBytes: (2.1 + n * 0.4) * 1e9,
    inSyncReplicas: 86 - (n === 3 ? 1 : 0), outOfSyncReplicas: n === 3 ? 1 : 0,
    logDirs: [{ path: `/var/lib/kafka/data-${n}`, totalBytes: 100e9, usableBytes: (72 - n * 4) * 1e9 }],
  }))),
  listBrokerConfigs: () => ok([
    { name: 'log.retention.hours', value: '168', source: 'DYNAMIC_BROKER_CONFIG', isSensitive: false, isReadOnly: false },
    { name: 'num.partitions', value: '6', source: 'STATIC_BROKER_CONFIG', isSensitive: false, isReadOnly: true },
    { name: 'auto.create.topics.enable', value: 'false', source: 'DYNAMIC_BROKER_CONFIG', isSensitive: false, isReadOnly: false },
    { name: 'message.max.bytes', value: '1048588', source: 'DEFAULT_CONFIG', isSensitive: false, isReadOnly: false },
    { name: 'min.insync.replicas', value: '2', source: 'DYNAMIC_BROKER_CONFIG', isSensitive: false, isReadOnly: false },
    { name: 'log.segment.bytes', value: '1073741824', source: 'DEFAULT_CONFIG', isSensitive: false, isReadOnly: false },
    { name: 'compression.type', value: 'producer', source: 'DEFAULT_CONFIG', isSensitive: false, isReadOnly: false },
    { name: 'ssl.keystore.password', value: null, source: 'STATIC_BROKER_CONFIG', isSensitive: true, isReadOnly: true },
  ]),
  listTopics: () => ok(topics),
  queryMessages: (_id, q) => ok(kafkaMessages(q.topic)),
  produceMessages: () => ok({ sentCount: 1, durationMs: 4 }),
  listConsumers: () => ok([
    { groupId: 'checkout-order-processor', state: 'Stable', protocolType: 'consumer', coordinatorId: 1, memberCount: 6, topics: ['orders.created'], totalLag: 128 },
    { groupId: 'payments-authorizer', state: 'Stable', protocolType: 'consumer', coordinatorId: 2, memberCount: 3, topics: ['payments.authorized'], totalLag: 0 },
    { groupId: 'inventory-reservation', state: 'PreparingRebalance', protocolType: 'consumer', coordinatorId: 3, memberCount: 2, topics: ['inventory.reserved'], totalLag: 4210 },
    { groupId: 'email-notifier', state: 'Empty', protocolType: 'consumer', coordinatorId: 1, memberCount: 0, topics: ['notifications.email'], totalLag: 812 },
  ]),
  getConsumerOffsets: () => ok(Array.from({ length: 12 }, (_, p) => ({
    topic: 'orders.created', partition: p, currentOffset: String(357800 + p * 11), logEndOffset: String(357810 + p * 11 + (p % 3) * 4), lag: 10 + (p % 3) * 4,
    memberId: `consumer-${(p % 6) + 1}-7f3a`, clientId: `order-processor-${(p % 6) + 1}`, host: `/10.0.4.${20 + (p % 6)}`,
  }))),
  listAcls: () => ok([
    { resourceType: 'TOPIC', resourceName: 'orders.', patternType: 'PREFIXED', principal: 'User:checkout-api', host: '*', operation: 'WRITE', permissionType: 'ALLOW' },
    { resourceType: 'TOPIC', resourceName: 'orders.created', patternType: 'LITERAL', principal: 'User:order-processor', host: '*', operation: 'READ', permissionType: 'ALLOW' },
    { resourceType: 'GROUP', resourceName: 'checkout-order-processor', patternType: 'LITERAL', principal: 'User:order-processor', host: '*', operation: 'READ', permissionType: 'ALLOW' },
    { resourceType: 'TOPIC', resourceName: 'payments.', patternType: 'PREFIXED', principal: 'User:analytics', host: '*', operation: 'WRITE', permissionType: 'DENY' },
    { resourceType: 'CLUSTER', resourceName: 'kafka-cluster', patternType: 'LITERAL', principal: 'User:admin', host: '*', operation: 'ALL', permissionType: 'ALLOW' },
  ]),
  listSchemas: () => ok([
    { subject: 'orders.created-value', latestVersion: 4, schemaType: 'AVRO', compatibility: 'BACKWARD', provider: 'confluent' },
    { subject: 'payments.authorized-value', latestVersion: 2, schemaType: 'AVRO', compatibility: 'FULL', provider: 'confluent' },
    { subject: 'customers.snapshot-value', latestVersion: 7, schemaType: 'JSON', compatibility: 'BACKWARD_TRANSITIVE', provider: 'confluent' },
    { subject: 'inventory.reserved-value', latestVersion: 1, schemaType: 'PROTOBUF', compatibility: 'NONE', provider: 'confluent' },
  ]),
  getSchemaVersion: (_id, subject, version) => ok({
    subject, version: typeof version === 'number' ? version : 4, id: 1042, schemaType: 'AVRO',
    schema: JSON.stringify({ type: 'record', name: 'OrderCreated', namespace: 'com.shop.orders', fields: [
      { name: 'order_id', type: 'string' }, { name: 'amount', type: 'double' }, { name: 'currency', type: 'string' },
      { name: 'payment_method', type: { type: 'enum', name: 'PaymentMethod', symbols: ['PIX', 'CREDIT_CARD', 'BOLETO', 'DEBIT_CARD'] } },
      { name: 'created_at', type: { type: 'long', logicalType: 'timestamp-millis' } },
    ] }),
  }),
  listConnectors: () => ok([
    { clusterId: 'connect-local', name: 'postgres-orders-source', type: 'source', connectorClass: 'io.debezium.connector.postgresql.PostgresConnector', state: 'RUNNING', tasksRunning: 1, tasksFailed: 0, tasksTotal: 1 },
    { clusterId: 'connect-local', name: 's3-orders-archive', type: 'sink', connectorClass: 'io.confluent.connect.s3.S3SinkConnector', state: 'RUNNING', tasksRunning: 3, tasksFailed: 0, tasksTotal: 3 },
    { clusterId: 'connect-local', name: 'elastic-search-sink', type: 'sink', connectorClass: 'io.confluent.connect.elasticsearch.ElasticsearchSinkConnector', state: 'FAILED', tasksRunning: 1, tasksFailed: 1, tasksTotal: 2 },
  ]),
};

// ---------------------------------------------------------------------------
// RabbitMQ
// ---------------------------------------------------------------------------
const queues = [
  { name: 'orders.process', type: 'quorum', state: 'running', consumers: 4, messagesReady: 1284, messagesUnacked: 32, publishRatePerSec: 85.2, deliverAckRatePerSec: 91.4, dlxExchange: 'orders.dlx' },
  { name: 'orders.process.dlq', type: 'classic', state: 'idle', consumers: 0, messagesReady: 57, messagesUnacked: 0, publishRatePerSec: 0.3, deliverAckRatePerSec: 0 },
  { name: 'payments.capture', type: 'quorum', state: 'running', consumers: 2, messagesReady: 12, messagesUnacked: 4, publishRatePerSec: 22.1, deliverAckRatePerSec: 22.4 },
  { name: 'emails.send', type: 'classic', state: 'flow', consumers: 1, messagesReady: 9420, messagesUnacked: 50, publishRatePerSec: 140.0, deliverAckRatePerSec: 38.5 },
  { name: 'audit.events', type: 'stream', state: 'running', consumers: 3, messagesReady: 254000, messagesUnacked: 0, publishRatePerSec: 310.7, deliverAckRatePerSec: 310.7 },
  { name: 'reports.generate', type: 'classic', state: 'idle', consumers: 0, messagesReady: 8, messagesUnacked: 0, publishRatePerSec: 0, deliverAckRatePerSec: 0 },
].map((q) => ({ vhost: '/', durable: true, autoDelete: false, messagesTotal: q.messagesReady + q.messagesUnacked, memoryBytes: 1_200_000 + q.messagesReady * 300, ...q }));

function rabbitMessages(queue) {
  return Array.from({ length: 30 }, (_, i) => {
    const payload = JSON.stringify({
      event: 'order.process', order_id: `ord_${77310 + i}`, amount: Number((89.9 + i * 7.5).toFixed(2)), currency: 'BRL',
      status: i % 5 === 0 ? 'retry' : 'pending', attempt: 1 + (i % 3), customer: { name: names[i % names.length], tier: i % 2 ? 'gold' : 'standard' },
    });
    return {
      id: `${queue}-${i}`, queue, vhost: '/', exchange: 'orders.topic', routingKey: i % 3 ? 'order.created.br' : 'order.created.mx',
      deliveryTag: i + 1, redelivered: i % 7 === 0, payload, payloadEncoding: 'string', sizeBytes: payload.length,
      contentType: 'application/json', messageId: `msg-${(0xbeef00 + i).toString(16)}`, correlationId: `corr-${4410 + i}`,
      timestamp: now - i * 12_000, headers: { 'x-tenant': 'br', 'x-retry-count': i % 3 },
      deaths: queue.endsWith('.dlq') ? [{ queue: 'orders.process', reason: i % 2 ? 'rejected' : 'expired', count: 1 + (i % 3), exchange: 'orders.topic', routingKeys: ['order.created.br'] }] : undefined,
    };
  });
}

const rabbitmq = {
  listNodes: () => ok([{ name: 'rabbit@forge-1', running: true, erlangVersion: '26.2.5', rabbitVersion: '3.13.7', memUsedBytes: 412e6, memLimitBytes: 3.2e9, memAlarm: false, diskFreeBytes: 61e9, diskFreeLimitBytes: 50e6, diskAlarm: false, fdUsed: 87, fdTotal: 1048576, uptimeMs: 5 * 86400e3 }]),
  listQueues: () => ok(queues),
  safePeek: (_id, req) => ok(rabbitMessages(req.queue)),
  getDlqGroups: () => ok([
    { groupKey: 'g1', reason: 'rejected', originQueue: 'orders.process', routingKey: 'order.created.br', exceptionHint: 'PaymentGatewayTimeoutException', totalDeaths: 88, messageCount: 34, sampleMessageIds: ['msg-1', 'msg-2'] },
    { groupKey: 'g2', reason: 'expired', originQueue: 'orders.process', routingKey: 'order.created.mx', exceptionHint: 'TTL 30000ms exceeded', totalDeaths: 23, messageCount: 19, sampleMessageIds: ['msg-3'] },
    { groupKey: 'g3', reason: 'delivery_limit', originQueue: 'orders.process', routingKey: 'order.created.br', exceptionHint: 'InvalidCpfException', totalDeaths: 12, messageCount: 4, sampleMessageIds: ['msg-4'] },
  ]),
  replayMessages: () => ok({ dryRun: true, attempted: 34, published: 34, failed: 0, durationMs: 412, errors: [] }),
  getTopology: () => ok({
    vhost: '/',
    exchanges: [
      { name: 'orders.topic', type: 'topic', durable: true, internal: false },
      { name: 'orders.dlx', type: 'fanout', durable: true, internal: false },
      { name: 'payments.direct', type: 'direct', durable: true, internal: false },
      { name: 'notifications.fanout', type: 'fanout', durable: true, internal: false },
    ],
    queues: queues.map((q) => ({ name: q.name, type: q.type, messagesTotal: q.messagesTotal, consumers: q.consumers, dlxExchange: q.dlxExchange })),
    bindings: [
      { source: 'orders.topic', destination: 'orders.process', destinationType: 'queue', routingKey: 'order.created.*', arguments: {} },
      { source: 'orders.dlx', destination: 'orders.process.dlq', destinationType: 'queue', routingKey: '#', arguments: {} },
      { source: 'orders.topic', destination: 'audit.events', destinationType: 'queue', routingKey: '#', arguments: {} },
      { source: 'payments.direct', destination: 'payments.capture', destinationType: 'queue', routingKey: 'capture', arguments: {} },
      { source: 'notifications.fanout', destination: 'emails.send', destinationType: 'queue', routingKey: '', arguments: {} },
      { source: 'orders.topic', destination: 'reports.generate', destinationType: 'queue', routingKey: 'order.report', arguments: {} },
    ],
  }),
  getHealthReport: () => ok([
    { id: 'h1', severity: 'critical', targetType: 'queue', targetName: 'emails.send', code: 'BACKLOG_GROWING', title: 'Backlog growing fast', detail: 'Publish rate (140/s) is 3.6x higher than ack rate (38.5/s).', metricValue: '+101.5 msg/s' },
    { id: 'h2', severity: 'warning', targetType: 'queue', targetName: 'orders.process.dlq', code: 'DLQ_ACCUMULATION', title: 'DLQ accumulating messages', detail: '57 dead-lettered messages, mostly PaymentGatewayTimeoutException.', metricValue: '57 msgs' },
    { id: 'h3', severity: 'warning', targetType: 'queue', targetName: 'reports.generate', code: 'NO_CONSUMERS', title: 'Queue with backlog and no consumers', detail: '8 ready messages with no consumer connected.', metricValue: '8 msgs' },
    { id: 'h4', severity: 'info', targetType: 'node', targetName: 'rabbit@forge-1', code: 'MEMORY_ALARM', title: 'Memory usage healthy', detail: '412 MB of 3.2 GB high watermark used (12.8%).', metricValue: '12.8%' },
  ]),
  getDrainForecast: () => ok([
    { queue: 'orders.process', messagesReady: 1284, publishRatePerSec: 85.2, consumeRatePerSec: 91.4, netDrainRatePerSec: 6.2, estimatedSecondsToDrain: 207, status: 'draining' },
    { queue: 'emails.send', messagesReady: 9420, publishRatePerSec: 140, consumeRatePerSec: 38.5, netDrainRatePerSec: -101.5, estimatedSecondsToDrain: null, status: 'growing' },
    { queue: 'payments.capture', messagesReady: 12, publishRatePerSec: 22.1, consumeRatePerSec: 22.4, netDrainRatePerSec: 0.3, estimatedSecondsToDrain: 40, status: 'draining' },
    { queue: 'reports.generate', messagesReady: 8, publishRatePerSec: 0, consumeRatePerSec: 0, netDrainRatePerSec: 0, estimatedSecondsToDrain: null, status: 'stalled' },
    { queue: 'orders.process.dlq', messagesReady: 57, publishRatePerSec: 0.3, consumeRatePerSec: 0, netDrainRatePerSec: -0.3, estimatedSecondsToDrain: null, status: 'growing' },
  ]),
};

// ---------------------------------------------------------------------------
// API completa (com fallback genérico para métodos não mockados)
// ---------------------------------------------------------------------------
const prefs = {
  portableMode: false, globalRequestTimeoutMs: 10000, customTrustCaPaths: [], soundAlertOnStreamMatch: false, defaultStreamPageSize: 50,
  dataMaskingRules: [
    { id: 'm1', name: 'Passwords', fieldPaths: ['$.password'], strategy: 'redact', enabled: true },
    { id: 'm2', name: 'CPF', fieldPaths: ['$.customer.cpf'], strategy: 'partial_mask', enabled: true },
  ],
};
const logs = [
  ['info', 'Connected to Local Kafka (Docker)'], ['info', 'Connected to Local RabbitMQ'], ['warn', 'Broker 3 reported 1 under-replicated partition'],
  ['info', 'Safe Peek on orders.process returned 30 messages (requeued)'], ['info', 'Local automation API listening on http://127.0.0.1:47821'],
].map(([level, message], i) => ({ id: `l${i}`, timestamp: new Date(now - i * 95_000).toISOString(), level, category: 'event', message }));

const fallback = (target) => new Proxy(target, {
  get: (t, prop) => (prop in t ? t[prop] : () => ok(undefined)),
});

window.messagesmith = {
  app: fallback({ getInfo: () => Promise.resolve({ version: '0.1.0', platform: 'win32', portableMode: false, configDir: 'C:/Users/dev/.messagesmith' }) }),
  brokers: fallback({
    list: () => Promise.resolve(brokers),
    connect: () => ok('connected'),
    disconnect: () => ok(undefined),
    test: () => Promise.resolve({ ok: true, latencyMs: 12, diagnostics: [] }),
    onStatusChange: () => () => {},
  }),
  prefs: fallback({
    get: () => Promise.resolve(prefs),
    update: (patch) => Promise.resolve({ ...prefs, ...patch }),
    listLogs: () => Promise.resolve(logs),
    diagnoseNetwork: (host, port) => Promise.resolve({ host, port, reachable: true, dnsResolvedIp: '127.0.0.1', tcpLatencyMs: 1 }),
  }),
  kafka: fallback(kafka),
  rabbitmq: fallback(rabbitmq),
  streams: fallback({ onBatch: () => () => {} }),
};
