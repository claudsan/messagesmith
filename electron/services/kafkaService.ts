import {
  AclOperationTypes,
  AclPermissionTypes,
  AclResourceTypes,
  ConfigResourceTypes,
  Kafka,
  logLevel,
  ResourcePatternTypes,
  type Admin,
  type Consumer,
  type KafkaConfig,
  type Producer,
  type SASLOptions,
} from 'kafkajs';
import fs from 'node:fs';
import crypto from 'node:crypto';
import type {
  BrokerProfile,
  KafkaAclEntry,
  KafkaBrokerInfo,
  KafkaClusterOverview,
  KafkaConfigEntry,
  KafkaConnectionConfig,
  KafkaConsumerGroupSummary,
  KafkaConsumerOffsetRow,
  KafkaMessageQuery,
  KafkaMessageRecord,
  KafkaOffsetResetRequest,
  KafkaProduceRequest,
  KafkaTopicSummary,
} from '../../shared/types';
import type { ConnectionStore } from './connectionStore';
import type { StreamManager } from './streamManager';
import { applyJsonDataMasking } from './dataMasking';

interface KafkaClientEntry {
  kafka: Kafka;
  admin: Admin;
  producer?: Producer;
}

export function renderDynamicTokens(template: string | null, counter: number): string | null {
  if (template === null) return null;
  return template
    .replace(/\{\{uuid\}\}/g, () => crypto.randomUUID())
    .replace(/\{\{counter\}\}/g, () => String(counter))
    .replace(/\{\{now\}\}/g, () => new Date().toISOString())
    .replace(/\{\{timestamp\}\}/g, () => String(Date.now()))
    .replace(/\{\{int:(\d+):(\d+)\}\}/g, (_m, minRaw, maxRaw) => {
      const min = Number(minRaw);
      const max = Number(maxRaw);
      if (max <= min) return String(min);
      return String(Math.floor(Math.random() * (max - min + 1)) + min);
    });
}

export function detectFormatHint(value: string | null): KafkaMessageRecord['formatHint'] {
  if (value === null) return 'null';
  const trimmed = value.trim();
  if ((trimmed.startsWith('{') && trimmed.endsWith('}')) || (trimmed.startsWith('[') && trimmed.endsWith(']'))) {
    return 'json';
  }
  if (trimmed.startsWith('<') && trimmed.endsWith('>')) {
    return 'xml';
  }
  return 'text';
}

/**
 * Extrai o Magic Byte (0x00) e o Schema ID (UInt32BE) do Confluent Wire Format.
 */
export function parseConfluentWireFormat(raw: Buffer | null): {
  schemaId?: number;
  payload: Buffer | null;
} {
  if (!raw) return { payload: null };
  if (raw.length >= 5 && raw[0] === 0x00) {
    const schemaId = raw.readUInt32BE(1);
    if (schemaId > 0) {
      return { schemaId, payload: raw.subarray(5) };
    }
  }
  return { payload: raw };
}

function decodeKafkaValue(
  raw: Buffer | null,
  trimAtBytes?: number,
): { value: string | null; schemaId?: number } {
  const { schemaId, payload } = parseConfluentWireFormat(raw);
  let value = payload ? payload.toString('utf8') : null;
  if (trimAtBytes && value && value.length > trimAtBytes) {
    value = `${value.slice(0, trimAtBytes)}... [trimmed]`;
  }
  return { value, schemaId };
}

export class KafkaService {
  private clients = new Map<string, KafkaClientEntry>();
  private activeStreamConsumers = new Map<string, Consumer>();

  constructor(
    private readonly store: ConnectionStore,
    private readonly streamManager: StreamManager,
  ) {}

  public async disconnect(brokerId: string): Promise<void> {
    const entry = this.clients.get(brokerId);
    if (!entry) return;
    try {
      await entry.producer?.disconnect();
      await entry.admin.disconnect();
    } finally {
      this.clients.delete(brokerId);
    }
  }

  public async stopStream(streamId: string): Promise<void> {
    const consumer = this.activeStreamConsumers.get(streamId);
    this.streamManager.stop(streamId);
    if (consumer) {
      this.activeStreamConsumers.delete(streamId);
      try {
        await consumer.stop();
        await consumer.disconnect();
      } catch {
        // Ignora erro ao encerrar stream
      }
    }
  }

  public async startTopicStream(
    streamId: string,
    brokerId: string,
    topic: string,
    filterText?: string,
  ): Promise<void> {
    await this.stopStream(streamId);
    const { kafka } = await this.getClient(brokerId);
    const consumer = kafka.consumer({ groupId: `messagesmith-spy-${streamId}` });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: false });

    this.streamManager.start({ streamId, brokerId, kind: 'kafka', target: topic, filterText });
    this.activeStreamConsumers.set(streamId, consumer);

    const normalizedFilter = filterText?.trim().toLowerCase();
    void consumer.run({
      eachMessage: async ({ partition, message }) => {
        const keyStr = message.key ? message.key.toString('utf8') : null;
        const { value: valStr, schemaId } = decodeKafkaValue(message.value);
        if (normalizedFilter) {
          const hay = `${keyStr ?? ''} ${valStr ?? ''}`.toLowerCase();
          if (!hay.includes(normalizedFilter)) return;
        }
        const headers: Record<string, string | null> = {};
        if (message.headers) {
          for (const [k, v] of Object.entries(message.headers)) {
            headers[k] = v === undefined ? null : Buffer.isBuffer(v) ? v.toString('utf8') : String(v);
          }
        }
        this.streamManager.pushRecord(streamId, {
          id: `${topic}-${partition}-${message.offset}`,
          topic,
          partition,
          offset: message.offset,
          timestamp: Number(message.timestamp || Date.now()),
          key: keyStr,
          value: valStr,
          rawSizeBytes: (message.key?.length ?? 0) + (message.value?.length ?? 0),
          headers,
          schemaId,
          formatHint: detectFormatHint(valStr),
        });
      },
    });
  }

  public async getClusterOverview(brokerId: string): Promise<KafkaClusterOverview> {
    const { admin } = await this.getClient(brokerId);
    const cluster = await admin.describeCluster();
    const topicNames = await admin.listTopics();
    const metadata = topicNames.length > 0 ? await admin.fetchTopicMetadata({ topics: topicNames }) : { topics: [] };

    let partitionCount = 0;
    let replicaCount = 0;
    let inSyncReplicas = 0;
    let underReplicatedPartitions = 0;
    let offlinePartitions = 0;

    for (const t of metadata.topics) {
      for (const p of t.partitions) {
        partitionCount += 1;
        replicaCount += p.replicas.length;
        inSyncReplicas += p.isr.length;
        if (p.isr.length < p.replicas.length) underReplicatedPartitions += 1;
        if (p.leader < 0) offlinePartitions += 1;
      }
    }

    const profile = this.store.getBroker(brokerId);
    const cfg = profile?.config.kind === 'kafka' ? profile.config : undefined;

    let aclView = false;
    try {
      await admin.describeAcls({
        resourceType: AclResourceTypes.ANY,
        resourcePatternType: ResourcePatternTypes.ANY,
        operation: AclOperationTypes.ANY,
        permissionType: AclPermissionTypes.ANY,
      });
      aclView = true;
    } catch {
      aclView = false;
    }

    return {
      clusterId: cluster.clusterId ?? 'unknown',
      controllerId: cluster.controller ?? -1,
      brokerCount: cluster.brokers.length,
      topicCount: topicNames.length,
      partitionCount,
      replicaCount,
      underReplicatedPartitions,
      offlinePartitions,
      enabledFeatures: [
        { name: 'Schema Registry', minVersion: cfg?.schemaRegistry?.url ? 1 : 0, maxVersion: cfg?.schemaRegistry?.url ? 1 : 0 },
        { name: 'Kafka Connect', minVersion: cfg?.connectEndpoints?.length ? 1 : 0, maxVersion: cfg?.connectEndpoints?.length ? 1 : 0 },
        { name: 'KSQL', minVersion: cfg?.ksqlDb?.url ? 1 : 0, maxVersion: cfg?.ksqlDb?.url ? 1 : 0 },
        { name: 'Topic Deletion', minVersion: 1, maxVersion: 1 },
        { name: 'ACL View', minVersion: aclView ? 1 : 0, maxVersion: aclView ? 1 : 0 },
        { name: 'ACL Edit', minVersion: aclView ? 1 : 0, maxVersion: aclView ? 1 : 0 },
        { name: 'In-Sync Replicas', minVersion: inSyncReplicas, maxVersion: replicaCount },
      ],
    };
  }

  public async listBrokers(brokerId: string): Promise<KafkaBrokerInfo[]> {
    const { admin } = await this.getClient(brokerId);
    const cluster = await admin.describeCluster();
    const topicNames = await admin.listTopics().catch(() => []);
    const metadata = topicNames.length > 0
      ? await admin.fetchTopicMetadata({ topics: topicNames }).catch(() => ({ topics: [] }))
      : { topics: [] };

    const statsByNode = new Map<number, { inSync: number; outOfSync: number }>();
    for (const b of cluster.brokers) {
      statsByNode.set(b.nodeId, { inSync: 0, outOfSync: 0 });
    }

    for (const t of metadata.topics) {
      for (const p of t.partitions) {
        const isrSet = new Set(p.isr);
        for (const r of p.replicas) {
          const st = statsByNode.get(r);
          if (!st) continue;
          if (isrSet.has(r)) st.inSync += 1;
          else st.outOfSync += 1;
        }
      }
    }

    // Busca logDirs via configs/admin quando disponível
    const results: KafkaBrokerInfo[] = [];
    for (const b of cluster.brokers) {
      const st = statsByNode.get(b.nodeId) ?? { inSync: 0, outOfSync: 0 };
      let logDirs: KafkaBrokerInfo['logDirs'] = [];
      try {
        const cfgs = await admin.describeConfigs({
          includeSynonyms: false,
          resources: [{ type: ConfigResourceTypes.BROKER, name: String(b.nodeId) }],
        });
        const dirsEntry = cfgs.resources[0]?.configEntries.find((c) => c.configName === 'log.dirs' || c.configName === 'log.dir');
        if (dirsEntry?.configValue) {
          logDirs = dirsEntry.configValue.split(',').map((p) => ({
            path: p.trim(),
            totalBytes: 0,
            usableBytes: 0,
          }));
        }
      } catch {
        // Ignora se broker não permitir describeConfigs
      }

      results.push({
        nodeId: b.nodeId,
        host: b.host,
        port: b.port,
        isController: b.nodeId === cluster.controller,
        status: 'online',
        segmentCount: 0,
        totalSizeBytes: 0,
        inSyncReplicas: st.inSync,
        outOfSyncReplicas: st.outOfSync,
        logDirs,
      });
    }

    return results.sort((a, b) => a.nodeId - b.nodeId);
  }

  public async listTopics(brokerId: string): Promise<KafkaTopicSummary[]> {
    const { admin } = await this.getClient(brokerId);
    const names = await admin.listTopics();
    if (names.length === 0) return [];

    const meta = await admin.fetchTopicMetadata({ topics: names });
    const summaries: KafkaTopicSummary[] = [];

    for (const t of meta.topics) {
      let underReplicatedCount = 0;
      let replicationFactor = 0;
      for (const p of t.partitions) {
        if (p.replicas.length > replicationFactor) replicationFactor = p.replicas.length;
        if (p.isr.length < p.replicas.length) underReplicatedCount += 1;
      }

      let messageCountEstimate = 0;
      try {
        const offsets = await admin.fetchTopicOffsets(t.name);
        for (const o of offsets) {
          messageCountEstimate += Math.max(0, Number(o.high) - Number(o.low));
        }
      } catch {
        // Alguns brokers restritos não expõem offsets para tópicos internos
      }

      summaries.push({
        name: t.name,
        isInternal: t.name.startsWith('__'),
        partitionCount: t.partitions.length,
        replicationFactor,
        underReplicatedCount,
        messageCountEstimate,
        sizeBytes: 0,
        cleanupPolicy: 'delete',
        retentionMs: -1,
      });
    }

    return summaries.sort((a, b) => a.name.localeCompare(b.name));
  }

  public async createTopic(
    brokerId: string,
    params: { name: string; partitions: number; replicationFactor: number; configs?: Record<string, string> },
  ): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    const configEntries = params.configs
      ? Object.entries(params.configs).map(([name, value]) => ({ name, value }))
      : [];
    await admin.createTopics({
      waitForLeaders: true,
      topics: [
        {
          topic: params.name,
          numPartitions: params.partitions,
          replicationFactor: params.replicationFactor,
          configEntries,
        },
      ],
    });
  }

  public async deleteTopic(brokerId: string, topic: string): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    await admin.deleteTopics({ topics: [topic] });
  }

  public async cloneTopic(brokerId: string, sourceTopic: string, targetTopic: string): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    const meta = await admin.fetchTopicMetadata({ topics: [sourceTopic] });
    const src = meta.topics[0];
    if (!src) throw new Error(`Tópico origem não encontrado: ${sourceTopic}`);

    const partitions = src.partitions.length || 1;
    const replicationFactor = src.partitions[0]?.replicas.length || 1;
    await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic: targetTopic, numPartitions: partitions, replicationFactor }],
    });
  }

  public async clearTopic(brokerId: string, topic: string): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    const offsets = await admin.fetchTopicOffsets(topic);
    if (offsets.length === 0) return;
    await admin.deleteTopicRecords({
      topic,
      partitions: offsets.map((o) => ({ partition: o.partition, offset: o.high })),
    });
  }

  public async recreateTopic(brokerId: string, topic: string): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    const meta = await admin.fetchTopicMetadata({ topics: [topic] });
    const src = meta.topics[0];
    const partitions = src?.partitions.length || 1;
    const replicationFactor = src?.partitions[0]?.replicas.length || 1;

    await admin.deleteTopics({ topics: [topic] });
    await new Promise((r) => setTimeout(r, 800));
    await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic, numPartitions: partitions, replicationFactor }],
    });
  }

  public async queryMessages(brokerId: string, query: KafkaMessageQuery): Promise<KafkaMessageRecord[]> {
    const { kafka, admin } = await this.getClient(brokerId);
    const topicOffsets = await admin.fetchTopicOffsets(query.topic);
    const targetPartitions = query.partitions?.length
      ? topicOffsets.filter((o) => query.partitions?.includes(o.partition))
      : topicOffsets;

    const totalAvailable = targetPartitions.reduce(
      (acc, p) => acc + Math.max(0, Number(p.high) - Number(p.low)),
      0,
    );
    if (totalAvailable === 0) return [];

    const groupId = `messagesmith-query-${crypto.randomUUID()}`;
    const consumer = kafka.consumer({ groupId });
    const records: KafkaMessageRecord[] = [];
    const normalizedFilter = query.textFilter?.trim().toLowerCase();

    try {
      await consumer.connect();
      await consumer.subscribe({ topic: query.topic, fromBeginning: query.mode === 'earliest' });

      await new Promise<void>((resolve) => {
        let settled = false;
        const done = () => {
          if (settled) return;
          settled = true;
          resolve();
        };

        const timer = setTimeout(done, 3500);

        void consumer
          .run({
            eachMessage: async ({ partition, message }) => {
              const keyStr = message.key ? message.key.toString('utf8') : null;
              const decoded = decodeKafkaValue(message.value, query.trimPayloadAtBytes);
              let valStr = decoded.value;

              if (normalizedFilter) {
                const hay = `${keyStr ?? ''} ${valStr ?? ''}`.toLowerCase();
                if (!hay.includes(normalizedFilter)) return;
              }

              const headers: Record<string, string | null> = {};
              if (message.headers) {
                for (const [k, v] of Object.entries(message.headers)) {
                  headers[k] = v === undefined ? null : Buffer.isBuffer(v) ? v.toString('utf8') : String(v);
                }
              }

              let maskedFields: string[] | undefined;
              if (query.applyDataMasking) {
                const masked = applyJsonDataMasking(valStr, this.store.getPreferences().dataMaskingRules);
                valStr = masked.value;
                if (masked.maskedFields.length > 0) maskedFields = masked.maskedFields;
              }

              records.push({
                id: `${query.topic}-${partition}-${message.offset}`,
                topic: query.topic,
                partition,
                offset: message.offset,
                timestamp: Number(message.timestamp || Date.now()),
                key: keyStr,
                value: valStr,
                rawSizeBytes: (message.key?.length ?? 0) + (message.value?.length ?? 0),
                headers,
                schemaId: decoded.schemaId,
                formatHint: detectFormatHint(valStr),
                maskedFields,
              });

              if (records.length >= query.pageSize) {
                clearTimeout(timer);
                done();
              }
            },
          })
          .then(() => {
            if (query.mode === 'latest') {
              for (const p of targetPartitions) {
                const low = BigInt(p.low);
                const high = BigInt(p.high);
                const desired = high - BigInt(query.pageSize);
                const seekOffset = desired > low ? desired : low;
                consumer.seek({ topic: query.topic, partition: p.partition, offset: seekOffset.toString() });
              }
            } else if (query.mode === 'offset' && query.offset !== undefined) {
              for (const p of targetPartitions) {
                consumer.seek({ topic: query.topic, partition: p.partition, offset: query.offset });
              }
            }
          });
      });
    } finally {
      await consumer.stop().catch(() => undefined);
      await consumer.disconnect().catch(() => undefined);
      await admin.deleteGroups([groupId]).catch(() => undefined);
    }

    return records.sort((a, b) => b.timestamp - a.timestamp);
  }

  public async produceMessages(
    brokerId: string,
    req: KafkaProduceRequest,
  ): Promise<{ sentCount: number; durationMs: number }> {
    const started = performance.now();
    const entry = await this.getClient(brokerId);
    if (!entry.producer) {
      entry.producer = entry.kafka.producer();
      await entry.producer.connect();
    }

    const total = Math.min(Math.max(req.batchCount ?? 1, 1), 500_000);
    const chunkSize = 500;
    let sentCount = 0;

    for (let offset = 0; offset < total; offset += chunkSize) {
      const count = Math.min(chunkSize, total - offset);
      const messages = Array.from({ length: count }, (_, idx) => {
        const seq = offset + idx + 1;
        const key = req.enableDynamicTokens ? renderDynamicTokens(req.key, seq) : req.key;
        const value = req.enableDynamicTokens ? renderDynamicTokens(req.value, seq) : req.value;
        const headers: Record<string, string> = {};
        for (const h of req.headers) {
          if (h.key.trim() && h.value !== null) {
            headers[h.key] = req.enableDynamicTokens ? (renderDynamicTokens(h.value, seq) ?? '') : h.value;
          }
        }
        return {
          partition: req.partition,
          key: key === null ? null : Buffer.from(key, 'utf8'),
          value: value === null ? null : Buffer.from(value, 'utf8'),
          headers,
        };
      });

      await entry.producer.send({ topic: req.topic, messages });
      sentCount += count;
    }

    return { sentCount, durationMs: Math.round(performance.now() - started) };
  }

  public async listConsumers(brokerId: string): Promise<KafkaConsumerGroupSummary[]> {
    const { admin } = await this.getClient(brokerId);
    const { groups } = await admin.listGroups();
    if (groups.length === 0) return [];

    const described = await admin.describeGroups(groups.map((g) => g.groupId));
    const result: KafkaConsumerGroupSummary[] = [];

    for (const g of described.groups) {
      const offsets = await this.getConsumerOffsets(brokerId, g.groupId).catch(() => []);
      const topics = Array.from(new Set(offsets.map((o) => o.topic)));
      const totalLag = offsets.reduce((sum, o) => sum + o.lag, 0);

      result.push({
        groupId: g.groupId,
        state: g.state as KafkaConsumerGroupSummary['state'],
        protocolType: g.protocolType,
        coordinatorId: -1,
        memberCount: g.members.length,
        topics,
        totalLag,
      });
    }

    return result.sort((a, b) => a.groupId.localeCompare(b.groupId));
  }

  public async getConsumerOffsets(brokerId: string, groupId: string): Promise<KafkaConsumerOffsetRow[]> {
    const { admin } = await this.getClient(brokerId);
    const groupOffsets = await admin.fetchOffsets({ groupId });
    const rows: KafkaConsumerOffsetRow[] = [];

    for (const topicEntry of groupOffsets) {
      const highLow = await admin.fetchTopicOffsets(topicEntry.topic).catch(() => []);
      const highByPartition = new Map(highLow.map((p) => [p.partition, p.high]));

      for (const p of topicEntry.partitions) {
        const leo = highByPartition.get(p.partition) ?? '0';
        const current = p.offset === '-1' ? '0' : p.offset;
        const lag = Math.max(0, Number(leo) - Number(current));
        rows.push({
          topic: topicEntry.topic,
          partition: p.partition,
          currentOffset: current,
          logEndOffset: leo,
          lag,
        });
      }
    }

    return rows;
  }

  public async resetConsumerOffsets(brokerId: string, req: KafkaOffsetResetRequest): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    if (req.strategy === 'earliest' || req.strategy === 'latest') {
      await admin.resetOffsets({
        groupId: req.groupId,
        topic: req.topic,
        earliest: req.strategy === 'earliest',
      });
      return;
    }

    if (req.strategy === 'timestamp' && req.targetTimestamp !== undefined) {
      const byTimestamp = await admin.fetchTopicOffsetsByTimestamp(req.topic, req.targetTimestamp);
      const filtered = req.partitions.length > 0
        ? byTimestamp.filter((p) => req.partitions.includes(p.partition))
        : byTimestamp;
      await admin.setOffsets({
        groupId: req.groupId,
        topic: req.topic,
        partitions: filtered.map((p) => ({ partition: p.partition, offset: p.offset })),
      });
      return;
    }

    if (req.strategy === 'offset' && req.targetOffset !== undefined) {
      const topicOffsets = await admin.fetchTopicOffsets(req.topic);
      const targetPartitions = req.partitions.length > 0
        ? topicOffsets.filter((p) => req.partitions.includes(p.partition))
        : topicOffsets;
      await admin.setOffsets({
        groupId: req.groupId,
        topic: req.topic,
        partitions: targetPartitions.map((p) => ({ partition: p.partition, offset: req.targetOffset! })),
      });
    }
  }

  public async deleteConsumerGroup(brokerId: string, groupId: string): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    await admin.deleteGroups([groupId]);
  }

  public async listBrokerConfigs(brokerId: string, nodeId: number): Promise<KafkaConfigEntry[]> {
    const { admin } = await this.getClient(brokerId);
    const res = await admin.describeConfigs({
      includeSynonyms: false,
      resources: [{ type: ConfigResourceTypes.BROKER, name: String(nodeId) }],
    });
    const entries = res.resources[0]?.configEntries ?? [];
    return entries
      .map((e) => ({
        name: e.configName,
        value: e.configValue,
        source: (e.isDefault ? 'DEFAULT_CONFIG' : 'DYNAMIC_BROKER_CONFIG') as KafkaConfigEntry['source'],
        isSensitive: e.isSensitive,
        isReadOnly: e.readOnly,
      }))
      .sort((a, b) => a.name.localeCompare(b.name));
  }

  public async alterBrokerConfig(
    brokerId: string,
    nodeId: number,
    entry: Pick<KafkaConfigEntry, 'name' | 'value'>,
  ): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    await admin.alterConfigs({
      validateOnly: false,
      resources: [
        {
          type: ConfigResourceTypes.BROKER,
          name: String(nodeId),
          configEntries: [{ name: entry.name, value: entry.value ?? '' }],
        },
      ],
    });
  }

  public async listAcls(brokerId: string): Promise<KafkaAclEntry[]> {
    const { admin } = await this.getClient(brokerId);
    const res = await admin.describeAcls({
      resourceType: AclResourceTypes.ANY,
      resourcePatternType: ResourcePatternTypes.ANY,
      operation: AclOperationTypes.ANY,
      permissionType: AclPermissionTypes.ANY,
    });

    const mapReverse = <T extends Record<string, number | string>>(enumObj: T, val: number): string => {
      const found = Object.entries(enumObj).find(([, v]) => v === val);
      return found ? found[0] : String(val);
    };

    const entries: KafkaAclEntry[] = [];
    for (const r of res.resources) {
      for (const acl of r.acls) {
        entries.push({
          resourceType: mapReverse(AclResourceTypes, r.resourceType) as KafkaAclEntry['resourceType'],
          resourceName: r.resourceName,
          patternType: mapReverse(ResourcePatternTypes, r.resourcePatternType) as KafkaAclEntry['patternType'],
          principal: acl.principal,
          host: acl.host,
          operation: mapReverse(AclOperationTypes, acl.operation) as KafkaAclEntry['operation'],
          permissionType: mapReverse(AclPermissionTypes, acl.permissionType) as KafkaAclEntry['permissionType'],
        });
      }
    }
    return entries;
  }

  public async createAcl(brokerId: string, acl: KafkaAclEntry): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    await admin.createAcls({
      acl: [
        {
          resourceType: AclResourceTypes[acl.resourceType],
          resourceName: acl.resourceName,
          resourcePatternType: ResourcePatternTypes[acl.patternType],
          principal: acl.principal,
          host: acl.host || '*',
          operation: AclOperationTypes[acl.operation],
          permissionType: AclPermissionTypes[acl.permissionType],
        },
      ],
    });
  }

  public async deleteAcl(brokerId: string, acl: KafkaAclEntry): Promise<void> {
    const { admin } = await this.getClient(brokerId);
    await admin.deleteAcls({
      filters: [
        {
          resourceType: AclResourceTypes[acl.resourceType],
          resourceName: acl.resourceName,
          resourcePatternType: ResourcePatternTypes[acl.patternType],
          principal: acl.principal,
          host: acl.host || '*',
          operation: AclOperationTypes[acl.operation],
          permissionType: AclPermissionTypes[acl.permissionType],
        },
      ],
    });
  }

  private async getClient(brokerId: string): Promise<KafkaClientEntry> {
    const existing = this.clients.get(brokerId);
    if (existing) return existing;

    const profile = this.store.getBroker(brokerId);
    if (!profile || profile.config.kind !== 'kafka') {
      throw new Error(`Perfil Kafka não encontrado: ${brokerId}`);
    }

    const kafka = new Kafka(this.buildKafkaConfig(profile));
    const admin = kafka.admin();
    await admin.connect();

    const entry: KafkaClientEntry = { kafka, admin };
    this.clients.set(brokerId, entry);
    return entry;
  }

  private buildKafkaConfig(profile: BrokerProfile): KafkaConfig {
    const cfg = profile.config as KafkaConnectionConfig;
    const useSsl = cfg.securityProtocol === 'SSL' || cfg.securityProtocol === 'SASL_SSL';

    let ssl: KafkaConfig['ssl'] = undefined;
    if (useSsl) {
      ssl = {
        rejectUnauthorized: cfg.tls?.rejectUnauthorized ?? true,
        ca: cfg.tls?.caPath ? [fs.readFileSync(cfg.tls.caPath, 'utf8')] : undefined,
        cert: cfg.tls?.certPath ? fs.readFileSync(cfg.tls.certPath, 'utf8') : undefined,
        key: cfg.tls?.keyPath ? fs.readFileSync(cfg.tls.keyPath, 'utf8') : undefined,
        passphrase: this.store.resolveSecret(cfg.tls?.passphraseRef),
      };
    }

    let sasl: SASLOptions | undefined = undefined;
    if (cfg.securityProtocol === 'SASL_PLAINTEXT' || cfg.securityProtocol === 'SASL_SSL') {
      const password = this.store.resolveSecret(cfg.sasl?.passwordRef) ?? '';
      const username = cfg.sasl?.username ?? '';
      const mech = cfg.sasl?.mechanism ?? 'PLAIN';
      if (mech === 'PLAIN') sasl = { mechanism: 'plain', username, password };
      else if (mech === 'SCRAM-SHA-256') sasl = { mechanism: 'scram-sha-256', username, password };
      else if (mech === 'SCRAM-SHA-512') sasl = { mechanism: 'scram-sha-512', username, password };
      else {
        throw new Error(`Mecanismo SASL ${mech} será acoplado na fase v1.`);
      }
    }

    return {
      clientId: cfg.clientId || 'messagesmith',
      brokers: cfg.bootstrapServers,
      connectionTimeout: cfg.connectionTimeoutMs || 5000,
      requestTimeout: cfg.requestTimeoutMs || 10000,
      logLevel: logLevel.WARN,
      ssl,
      sasl,
    };
  }
}
