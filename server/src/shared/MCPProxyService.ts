import { EventEmitter } from "node:events";
import { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import { isJSONRPCRequest } from "@modelcontextprotocol/sdk/types.js";
import { ConnectionStatus, MCPProxyOptions, ServerConfig, Logger } from "./types.js";
import { ConsoleLogger } from "./utils.js";
import { TransportFactory } from "./TransportFactory.js";

type StatusType = ConnectionStatus["status"];

interface ConnectionRecord {
  id: string;
  client: Transport;
  server: Transport;
  status: StatusType;
  lastActivity: number;
  errorCount: number;
  cleanupTimer?: NodeJS.Timeout;
}

const DEFAULT_MAX_CONNECTIONS = 100;
const DEFAULT_INACTIVITY_TIMEOUT_MS = 5 * 60 * 1000; // 5 minutes

export interface CreateConnectionParams {
  sessionId: string;
  clientTransport: Transport;
  serverTransport: Transport;
}

export type MCPProxyServiceEvents =
  | "connection:created"
  | "connection:closed"
  | "connection:error"
  | "connection:status"
  | "connection:evicted";

export class MCPProxyService extends EventEmitter {
  private readonly logger: Logger;
  private readonly maxConnections: number;
  private readonly inactivityTimeoutMs: number;
  private readonly transportFactory: TransportFactory;

  private readonly connections = new Map<string, ConnectionRecord>();

  constructor(options: MCPProxyOptions = {}) {
    super();
    this.logger = options.logger ?? new ConsoleLogger();
    this.maxConnections = options.maxConnections ?? DEFAULT_MAX_CONNECTIONS;
    this.inactivityTimeoutMs =
      options.connectionTimeout ?? DEFAULT_INACTIVITY_TIMEOUT_MS;
    this.transportFactory = new TransportFactory({ logger: this.logger });
  }

  createConnection({
    sessionId,
    clientTransport,
    serverTransport,
  }: CreateConnectionParams): void {
    if (this.connections.size >= this.maxConnections) {
      const evicted = this.evictOldestConnection();
      if (!evicted) {
        throw new Error(
          `Maximum connections (${this.maxConnections}) reached and no evictable connection found`
        );
      }
    }

    const record: ConnectionRecord = {
      id: sessionId,
      client: clientTransport,
      server: serverTransport,
      status: "connecting",
      lastActivity: Date.now(),
      errorCount: 0,
    };
    this.connections.set(sessionId, record);
    this.emitEvent("connection:created", sessionId, record);
    this.updateStatus(sessionId, "connecting");

    this.bridgeTransports(sessionId, record);
    this.resetCleanupTimer(sessionId);
  }

  async closeConnection(sessionId: string): Promise<void> {
    const rec = this.connections.get(sessionId);
    if (!rec) return;

    this.logger.info(`Cleaning up connection ${sessionId}`);
    clearTimeout(rec.cleanupTimer);
    this.connections.delete(sessionId);
    try {
      await Promise.allSettled([
        rec.client.close(),
        rec.server.close(),
      ]);
    } finally {
      this.updateStatus(sessionId, "disconnected");
      this.emitEvent("connection:closed", sessionId);
    }
  }

  getStatus(sessionId: string): ConnectionStatus | undefined {
    const rec = this.connections.get(sessionId);
    if (!rec) return undefined;
    return {
      id: rec.id,
      status: rec.status,
      lastActivity: new Date(rec.lastActivity),
      errorCount: rec.errorCount,
    };
  }

  getAllStatuses(): ConnectionStatus[] {
    return Array.from(this.connections.values()).map((rec) => ({
      id: rec.id,
      status: rec.status,
      lastActivity: new Date(rec.lastActivity),
      errorCount: rec.errorCount,
    }));
  }

  async createSSETransport(
    config: ServerConfig,
    headers?: Record<string, string>
  ): Promise<Transport> {
    const cfg: ServerConfig = { ...config, type: "sse" } as ServerConfig;
    return this.transportFactory.createTransport(cfg, headers);
  }

  async createStreamableHTTPTransport(
    config: ServerConfig,
    headers?: Record<string, string>
  ): Promise<Transport> {
    const cfg: ServerConfig = {
      ...config,
      type: "streamable-http",
    } as ServerConfig;
    return this.transportFactory.createTransport(cfg, headers);
  }

  private bridgeTransports(sessionId: string, record: ConnectionRecord) {
    const { client, server } = record;
    let clientClosed = false;
    let serverClosed = false;

    const onClientError = (error: Error) => {
      record.errorCount += 1;
      this.logger.error(`Error from client [${sessionId}]:`, error);
      this.emitEvent("connection:error", sessionId, error);
      this.updateStatus(sessionId, "error");
    };

    const onServerError = (error: Error) => {
      record.errorCount += 1;
      this.logger.error(`Error from MCP server [${sessionId}]:`, error);
      this.emitEvent("connection:error", sessionId, error);
      this.updateStatus(sessionId, "error");
    };

    client.onmessage = (message) => {
      record.lastActivity = Date.now();
      this.resetCleanupTimer(sessionId);
      if (record.status !== "connected") this.updateStatus(sessionId, "connected");
      server.send(message).catch((error) => {
        if (isJSONRPCRequest(message) && !clientClosed) {
          const errorResponse = {
            jsonrpc: "2.0" as const,
            id: message.id,
            error: {
              code: -32001,
              message: (error as Error).message,
              data: error,
            },
          };
          client.send(errorResponse).catch(onClientError);
        }
      });
    };

    server.onmessage = (message) => {
      record.lastActivity = Date.now();
      this.resetCleanupTimer(sessionId);
      if (record.status !== "connected") this.updateStatus(sessionId, "connected");
      client.send(message).catch(onClientError);
    };

    client.onclose = () => {
      if (serverClosed) return;
      clientClosed = true;
      server.close().catch(onServerError);
      void this.closeConnection(sessionId);
    };

    server.onclose = () => {
      if (clientClosed) return;
      serverClosed = true;
      client.close().catch(onClientError);
      void this.closeConnection(sessionId);
    };

    client.onerror = onClientError;
    server.onerror = onServerError;
  }

  private resetCleanupTimer(sessionId: string) {
    const rec = this.connections.get(sessionId);
    if (!rec) return;
    if (rec.cleanupTimer) clearTimeout(rec.cleanupTimer);
    if (this.inactivityTimeoutMs <= 0) return;
    rec.cleanupTimer = setTimeout(() => {
      this.logger.warn(
        `Connection ${sessionId} inactive for ${this.inactivityTimeoutMs}ms. Auto-closing.`
      );
      void this.closeConnection(sessionId);
    }, this.inactivityTimeoutMs);
  }

  private evictOldestConnection(): string | null {
    let oldest: ConnectionRecord | null = null;
    for (const rec of this.connections.values()) {
      if (!oldest || rec.lastActivity < oldest.lastActivity) {
        oldest = rec;
      }
    }
    if (!oldest) return null;
    const id = oldest.id;
    this.emitEvent("connection:evicted", id);
    void this.closeConnection(id);
    return id;
  }

  private updateStatus(sessionId: string, status: StatusType) {
    const rec = this.connections.get(sessionId);
    if (!rec) return;
    rec.status = status;
    this.emitEvent("connection:status", sessionId, this.getStatus(sessionId));
  }

  private emitEvent(event: MCPProxyServiceEvents, ...args: any[]) {
    try {
      this.emit(event, ...args);
    } catch (e) {
      this.logger.error(`Error emitting event ${event}:`, e);
    }
  }
}
