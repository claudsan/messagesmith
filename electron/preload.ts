import { contextBridge, ipcRenderer, type IpcRendererEvent } from 'electron';
import {
  IPC_CHANNELS,
  type BrokerStatusEvent,
  type MessageSmithApi,
} from '../shared/ipc';
import type { StreamBatchEvent } from '../shared/types';

function subscribe<T>(channel: string, cb: (payload: T) => void): () => void {
  const listener = (_event: IpcRendererEvent, payload: T) => cb(payload);
  ipcRenderer.on(channel, listener);
  return () => {
    ipcRenderer.removeListener(channel, listener);
  };
}

const api: MessageSmithApi = {
  app: {
    getInfo: () => ipcRenderer.invoke(IPC_CHANNELS.APP_GET_INFO),
    minimize: () => ipcRenderer.invoke(IPC_CHANNELS.WINDOW_MINIMIZE),
    maximize: () => ipcRenderer.invoke(IPC_CHANNELS.WINDOW_MAXIMIZE),
    close: () => ipcRenderer.invoke(IPC_CHANNELS.WINDOW_CLOSE),
  },
  brokers: {
    list: () => ipcRenderer.invoke(IPC_CHANNELS.BROKER_LIST),
    save: (profile, secrets) => ipcRenderer.invoke(IPC_CHANNELS.BROKER_SAVE, profile, secrets),
    delete: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.BROKER_DELETE, brokerId),
    test: (profile, secrets) => ipcRenderer.invoke(IPC_CHANNELS.BROKER_TEST, profile, secrets),
    connect: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.BROKER_CONNECT, brokerId),
    disconnect: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.BROKER_DISCONNECT, brokerId),
    onStatusChange: (cb) => subscribe<BrokerStatusEvent>(IPC_CHANNELS.BROKER_STATUS_EVENT, cb),
  },
  prefs: {
    get: () => ipcRenderer.invoke(IPC_CHANNELS.PREFS_GET),
    update: (patch) => ipcRenderer.invoke(IPC_CHANNELS.PREFS_UPDATE, patch),
    diagnoseNetwork: (host, port, useTls) => ipcRenderer.invoke(IPC_CHANNELS.NET_DIAGNOSE, host, port, useTls),
    listLogs: () => ipcRenderer.invoke(IPC_CHANNELS.LOGS_LIST),
  },
  kafka: {
    getClusterOverview: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CLUSTER_OVERVIEW, brokerId),
    listBrokers: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_BROKERS_LIST, brokerId),
    listBrokerConfigs: (brokerId, nodeId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_BROKER_CONFIGS_LIST, brokerId, nodeId),
    alterBrokerConfig: (brokerId, nodeId, entry) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_BROKER_CONFIG_ALTER, brokerId, nodeId, entry),
    listTopics: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_TOPICS_LIST, brokerId),
    createTopic: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_TOPIC_CREATE, brokerId, params),
    deleteTopic: (brokerId, topic) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_TOPIC_DELETE, brokerId, topic),
    cloneTopic: (brokerId, sourceTopic, targetTopic) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_TOPIC_CLONE, brokerId, sourceTopic, targetTopic),
    clearTopic: (brokerId, topic) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_TOPIC_CLEAR, brokerId, topic),
    recreateTopic: (brokerId, topic) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_TOPIC_RECREATE, brokerId, topic),
    queryMessages: (brokerId, query) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_MESSAGES_QUERY, brokerId, query),
    produceMessages: (brokerId, req) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_MESSAGES_PRODUCE, brokerId, req),
    listConsumers: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONSUMERS_LIST, brokerId),
    deleteConsumerGroup: (brokerId, groupId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONSUMER_DELETE, brokerId, groupId),
    getConsumerOffsets: (brokerId, groupId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONSUMER_OFFSETS, brokerId, groupId),
    resetConsumerOffsets: (brokerId, req) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONSUMER_RESET, brokerId, req),
    listAcls: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_ACLS_LIST, brokerId),
    createAcl: (brokerId, acl) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_ACL_CREATE, brokerId, acl),
    deleteAcl: (brokerId, acl) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_ACL_DELETE, brokerId, acl),
    listSchemas: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_SCHEMAS_LIST, brokerId),
    getSchemaVersion: (brokerId, subject, version) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_SCHEMA_VERSION, brokerId, subject, version),
    registerSchema: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_SCHEMA_REGISTER, brokerId, params),
    deleteSchema: (brokerId, subject, permanent) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_SCHEMA_DELETE, brokerId, subject, permanent),
    setSchemaCompatibility: (brokerId, subject, compatibility) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_SCHEMA_SET_COMPAT, brokerId, subject, compatibility),
    listConnectors: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONNECTORS_LIST, brokerId),
    connectorAction: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONNECTOR_ACTION, brokerId, params),
    upsertConnector: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_CONNECTOR_UPSERT, brokerId, params),
    executeKsql: (brokerId, statement) => ipcRenderer.invoke(IPC_CHANNELS.KAFKA_KSQL_EXECUTE, brokerId, statement),
  },
  rabbitmq: {
    listNodes: (brokerId) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_NODES_LIST, brokerId),
    listQueues: (brokerId, vhost) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_QUEUES_LIST, brokerId, vhost),
    createQueue: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_QUEUE_CREATE, brokerId, params),
    deleteQueue: (brokerId, vhost, queue) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_QUEUE_DELETE, brokerId, vhost, queue),
    purgeQueue: (brokerId, vhost, queue) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_QUEUE_PURGE, brokerId, vhost, queue),
    publishMessage: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_PUBLISH, brokerId, params),
    safePeek: (brokerId, req) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_SAFE_PEEK, brokerId, req),
    getDlqGroups: (brokerId, vhost, queue) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_DLQ_GROUPS, brokerId, vhost, queue),
    replayMessages: (brokerId, req) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_REPLAY, brokerId, req),
    getTopology: (brokerId, vhost) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_TOPOLOGY_GET, brokerId, vhost),
    createExchange: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_EXCHANGE_CREATE, brokerId, params),
    createBinding: (brokerId, params) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_BINDING_CREATE, brokerId, params),
    getHealthReport: (brokerId, vhost) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_HEALTH_REPORT, brokerId, vhost),
    getDrainForecast: (brokerId, vhost) => ipcRenderer.invoke(IPC_CHANNELS.RABBIT_DRAIN_FORECAST, brokerId, vhost),
  },
  streams: {
    start: (payload) => ipcRenderer.invoke(IPC_CHANNELS.STREAM_START, payload),
    stop: (streamId) => ipcRenderer.invoke(IPC_CHANNELS.STREAM_STOP, streamId),
    onBatch: (cb) => subscribe<StreamBatchEvent>(IPC_CHANNELS.STREAM_BATCH_EVENT, cb),
  },
};

contextBridge.exposeInMainWorld('messagesmith', api);
