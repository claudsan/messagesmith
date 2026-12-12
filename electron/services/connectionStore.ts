import { app, safeStorage } from 'electron';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import type { AppLogEntry, AppPreferences, BrokerProfile } from '../../shared/types';

interface PersistedState {
  brokers: BrokerProfile[];
  secrets: Record<string, string>; // secretRef -> base64(safeStorage.encryptString) ou fallback local
  preferences: AppPreferences;
}

const DEFAULT_PREFERENCES: AppPreferences = {
  portableMode: false,
  globalRequestTimeoutMs: 10_000,
  customTrustCaPaths: [],
  soundAlertOnStreamMatch: false,
  defaultStreamPageSize: 100,
  dataMaskingRules: [],
};

/**
 * Gerencia perfis multi-broker, preferências e segredos locais.
 * Suporta modo portátil (armazenando dados ao lado do executável quando `portable.flag` existir).
 */
export class ConnectionStore {
  private readonly configDir: string;
  private readonly storeFilePath: string;
  private readonly portableMode: boolean;
  private state: PersistedState;
  private logs: AppLogEntry[] = [];

  constructor() {
    const portableDir = path.join(path.dirname(process.execPath), 'messagesmith-data');
    const hasPortableFlag = fs.existsSync(path.join(path.dirname(process.execPath), 'portable.flag'));

    this.portableMode = hasPortableFlag;
    this.configDir = hasPortableFlag ? portableDir : app.getPath('userData');
    this.storeFilePath = path.join(this.configDir, 'messagesmith-store.json');

    fs.mkdirSync(this.configDir, { recursive: true });
    this.state = this.loadState();
  }

  public isPortable(): boolean {
    return this.portableMode;
  }

  public getConfigDir(): string {
    return this.configDir;
  }

  public listBrokers(): BrokerProfile[] {
    return this.state.brokers;
  }

  public getBroker(brokerId: string): BrokerProfile | undefined {
    return this.state.brokers.find((b) => b.id === brokerId);
  }

  public saveBroker(
    profile: BrokerProfile,
    secrets?: { password?: string; passphrase?: string; oauthSecret?: string },
  ): BrokerProfile {
    const now = new Date().toISOString();
    const updated: BrokerProfile = {
      ...profile,
      updatedAt: now,
      createdAt: profile.createdAt || now,
    };

    if (secrets?.password !== undefined) {
      const ref = this.storeSecret(secrets.password);
      if (updated.config.kind === 'kafka' && updated.config.sasl) {
        updated.config.sasl.passwordRef = ref;
      } else if (updated.config.kind === 'rabbitmq') {
        updated.config.passwordRef = ref;
      }
    }

    if (secrets?.passphrase !== undefined && updated.config.tls) {
      updated.config.tls.passphraseRef = this.storeSecret(secrets.passphrase);
    }

    if (secrets?.oauthSecret !== undefined && updated.config.kind === 'kafka' && updated.config.sasl) {
      updated.config.sasl.oauthClientSecretRef = this.storeSecret(secrets.oauthSecret);
    }

    const idx = this.state.brokers.findIndex((b) => b.id === updated.id);
    if (idx >= 0) {
      this.state.brokers[idx] = updated;
    } else {
      this.state.brokers.push(updated);
    }

    this.persist();
    this.appendLog('info', 'event', `Perfil salvo: ${updated.name} (${updated.kind})`, updated.id);
    return updated;
  }

  public deleteBroker(brokerId: string): void {
    const target = this.getBroker(brokerId);
    this.state.brokers = this.state.brokers.filter((b) => b.id !== brokerId);
    this.persist();
    if (target) {
      this.appendLog('info', 'event', `Perfil removido: ${target.name}`, brokerId);
    }
  }

  public getPreferences(): AppPreferences {
    return this.state.preferences;
  }

  public updatePreferences(patch: Partial<AppPreferences>): AppPreferences {
    this.state.preferences = { ...this.state.preferences, ...patch };
    this.persist();
    return this.state.preferences;
  }

  public resolveSecret(secretRef?: string): string | undefined {
    if (!secretRef) return undefined;
    const raw = this.state.secrets[secretRef];
    if (!raw) return undefined;

    if (safeStorage.isEncryptionAvailable()) {
      try {
        return safeStorage.decryptString(Buffer.from(raw, 'base64'));
      } catch {
        return undefined;
      }
    }
    return Buffer.from(raw, 'base64').toString('utf8');
  }

  public appendLog(
    level: AppLogEntry['level'],
    category: AppLogEntry['category'],
    message: string,
    brokerId?: string,
    detail?: string,
  ): void {
    this.logs.unshift({
      id: crypto.randomUUID(),
      timestamp: new Date().toISOString(),
      level,
      category,
      brokerId,
      message,
      detail,
    });
    if (this.logs.length > 500) {
      this.logs.length = 500;
    }
  }

  public listLogs(): AppLogEntry[] {
    return this.logs;
  }

  private storeSecret(plain: string): string {
    const ref = `sec_${crypto.randomUUID()}`;
    if (safeStorage.isEncryptionAvailable()) {
      const encrypted = safeStorage.encryptString(plain);
      this.state.secrets[ref] = encrypted.toString('base64');
    } else {
      this.state.secrets[ref] = Buffer.from(plain, 'utf8').toString('base64');
    }
    return ref;
  }

  private loadState(): PersistedState {
    if (!fs.existsSync(this.storeFilePath)) {
      return {
        brokers: [],
        secrets: {},
        preferences: { ...DEFAULT_PREFERENCES, portableMode: this.portableMode },
      };
    }

    try {
      const raw = fs.readFileSync(this.storeFilePath, 'utf8');
      const parsed = JSON.parse(raw) as Partial<PersistedState>;
      return {
        brokers: parsed.brokers ?? [],
        secrets: parsed.secrets ?? {},
        preferences: { ...DEFAULT_PREFERENCES, ...(parsed.preferences ?? {}), portableMode: this.portableMode },
      };
    } catch {
      return {
        brokers: [],
        secrets: {},
        preferences: { ...DEFAULT_PREFERENCES, portableMode: this.portableMode },
      };
    }
  }

  private persist(): void {
    fs.writeFileSync(this.storeFilePath, JSON.stringify(this.state, null, 2), 'utf8');
  }
}
