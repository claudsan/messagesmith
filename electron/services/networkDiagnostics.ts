import net from 'node:net';
import tls from 'node:tls';
import dns from 'node:dns/promises';
import type {
  BrokerProfile,
  ConnectionTestResult,
  NetworkDiagnosticResult,
} from '../../shared/types';

/**
 * Executa diagnóstico TCP/DNS/TLS real contra um host:port.
 * Usado tanto no utilitário "Diagnóstico de Rede" quanto no teste de conexão de brokers.
 */
export async function diagnoseTcpEndpoint(
  host: string,
  port: number,
  useTls: boolean,
  timeoutMs = 4000,
): Promise<NetworkDiagnosticResult> {
  let dnsResolvedIp: string | undefined;
  try {
    const resolved = await dns.lookup(host);
    dnsResolvedIp = resolved.address;
  } catch (err) {
    return {
      host,
      port,
      reachable: false,
      error: `Falha DNS: ${err instanceof Error ? err.message : String(err)}`,
    };
  }

  const started = performance.now();

  return new Promise((resolve) => {
    let settled = false;
    const finish = (result: NetworkDiagnosticResult) => {
      if (settled) return;
      settled = true;
      resolve(result);
    };

    if (useTls) {
      const socket = tls.connect(
        { host, port, rejectUnauthorized: false, servername: host },
        () => {
          const latency = Math.round(performance.now() - started);
          const cert = socket.getPeerCertificate();
          const protocol = socket.getProtocol() ?? undefined;
          const rawIssuer = cert?.issuer?.CN ?? cert?.issuer?.O;
          const tlsIssuer = Array.isArray(rawIssuer) ? rawIssuer[0] : rawIssuer;
          socket.destroy();
          finish({
            host,
            port,
            reachable: true,
            dnsResolvedIp,
            tcpLatencyMs: latency,
            tlsHandshakeOk: true,
            tlsProtocol: protocol,
            tlsIssuer,
          });
        },
      );
      socket.setTimeout(timeoutMs);
      socket.on('timeout', () => {
        socket.destroy();
        finish({ host, port, reachable: false, dnsResolvedIp, error: `Timeout TLS (${timeoutMs}ms)` });
      });
      socket.on('error', (err) => {
        socket.destroy();
        const msg =
          err.message ||
          (err instanceof AggregateError && err.errors.length > 0
            ? err.errors.map((e) => (e instanceof Error ? e.message : String(e))).join('; ')
            : (err as NodeJS.ErrnoException).code || String(err));
        finish({ host, port, reachable: false, dnsResolvedIp, error: msg || 'Connection refused' });
      });
    } else {
      const socket = net.createConnection({ host, port });
      socket.setTimeout(timeoutMs);
      socket.on('connect', () => {
        const latency = Math.round(performance.now() - started);
        socket.destroy();
        finish({
          host,
          port,
          reachable: true,
          dnsResolvedIp,
          tcpLatencyMs: latency,
        });
      });
      socket.on('timeout', () => {
        socket.destroy();
        finish({ host, port, reachable: false, dnsResolvedIp, error: `Timeout TCP (${timeoutMs}ms)` });
      });
      socket.on('error', (err) => {
        socket.destroy();
        const msg =
          err.message ||
          (err instanceof AggregateError && err.errors.length > 0
            ? err.errors.map((e) => (e instanceof Error ? e.message : String(e))).join('; ')
            : (err as NodeJS.ErrnoException).code || String(err));
        finish({ host, port, reachable: false, dnsResolvedIp, error: msg || 'Connection refused' });
      });
    }
  });
}

/**
 * Testa conectividade de um perfil Kafka ou RabbitMQ validando endpoints TCP/TLS.
 */
export async function testBrokerProfileConnection(profile: BrokerProfile): Promise<ConnectionTestResult> {
  const started = performance.now();
  const diagnostics: ConnectionTestResult['diagnostics'] = [];

  if (profile.config.kind === 'kafka') {
    const firstBootstrap = profile.config.bootstrapServers[0] ?? 'localhost:9092';
    const [host, rawPort] = firstBootstrap.split(':');
    const port = Number(rawPort || 9092);
    const useTls = profile.config.securityProtocol === 'SSL' || profile.config.securityProtocol === 'SASL_SSL';

    const netRes = await diagnoseTcpEndpoint(host, port, useTls, profile.config.connectionTimeoutMs);
    diagnostics.push({
      step: `Bootstrap ${host}:${port} (${profile.config.securityProtocol})`,
      ok: netRes.reachable,
      detail: netRes.reachable
        ? `Conectado em ${netRes.tcpLatencyMs}ms (IP ${netRes.dnsResolvedIp ?? '?'})`
        : (netRes.error ?? 'Falha de conexão'),
      durationMs: netRes.tcpLatencyMs ?? 0,
    });

    return {
      ok: netRes.reachable,
      latencyMs: Math.round(performance.now() - started),
      error: netRes.reachable ? undefined : netRes.error,
      diagnostics,
    };
  }

  // RabbitMQ
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(profile.config.amqpUrl);
  } catch {
    return {
      ok: false,
      latencyMs: 0,
      error: 'AMQP URL inválida',
      diagnostics: [{ step: 'Validar AMQP URL', ok: false, detail: profile.config.amqpUrl, durationMs: 0 }],
    };
  }

  const host = parsedUrl.hostname || 'localhost';
  const port = Number(parsedUrl.port || (profile.config.useAmqps ? 5671 : 5672));
  const netRes = await diagnoseTcpEndpoint(host, port, profile.config.useAmqps, profile.config.requestTimeoutMs);

  diagnostics.push({
    step: `AMQP ${host}:${port} (${profile.config.useAmqps ? 'AMQPS' : 'AMQP'})`,
    ok: netRes.reachable,
    detail: netRes.reachable
      ? `Conectado em ${netRes.tcpLatencyMs}ms`
      : (netRes.error ?? 'Falha de conexão'),
    durationMs: netRes.tcpLatencyMs ?? 0,
  });

  try {
    const mgmtUrl = new URL(profile.config.managementUrl);
    const mgmtPort = Number(mgmtUrl.port || (mgmtUrl.protocol === 'https:' ? 443 : 15672));
    const mgmtRes = await diagnoseTcpEndpoint(
      mgmtUrl.hostname,
      mgmtPort,
      mgmtUrl.protocol === 'https:',
      profile.config.requestTimeoutMs,
    );
    diagnostics.push({
      step: `Management API ${mgmtUrl.hostname}:${mgmtPort}`,
      ok: mgmtRes.reachable,
      detail: mgmtRes.reachable
        ? `Acessível em ${mgmtRes.tcpLatencyMs}ms`
        : (mgmtRes.error ?? 'Management plugin inacessível'),
      durationMs: mgmtRes.tcpLatencyMs ?? 0,
    });
  } catch {
    // Ignora se managementUrl inválida
  }

  return {
    ok: netRes.reachable,
    latencyMs: Math.round(performance.now() - started),
    error: netRes.reachable ? undefined : netRes.error,
    diagnostics,
  };
}
