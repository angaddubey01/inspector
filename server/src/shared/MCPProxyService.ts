import { EventEmitter } from "node:events";

import { SSEServerTransport } from "@modelcontextprotocol/sdk/server/sse.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";

import mcpProxy from "../mcpProxy.js";
import {
  ConnectionStatus,
  Logger,
  MCPProxyOptions,
  ServerConfig,
} from "./types.js";
import { ConsoleLogger, generateSessionId } from "./utils.js";
import { TransportFactory } from "./TransportFactory.js";

interface ConnectionRecord {
  sessionId: string;
  config: ServerConfig;
  backingTransport: Transport;
  webAppTransport?: Transport;
  status: ConnectionStatus;
}

export class MCPProxyService extends EventEmitter {
  private connections: Map<string, ConnectionRecord> = new Map();
  private logger: Logger;
  private maxConnections: number;
  private transportFactory: TransportFactory;

  constructor(options: MCPProxyOptions = {}) {
    super();
    this.logger = options.logger || new ConsoleLogger();
    this.maxConnections = options.maxConnections || 100;
    this.transportFactory = new TransportFactory({
      logger: this.logger,
      defaultTimeout: options.connectionTimeout,
    });
  }

  getConnection(sessionId: string): ConnectionRecord | undefined {
    return this.connections.get(sessionId);
  }

  getStatus(sessionId: string): ConnectionStatus | undefined {
    return this.connections.get(sessionId)?.status;
  }

  listStatuses(): ConnectionStatus[] {
    return Array.from(this.connections.values()).map((c) => c.status);
  }

  async createConnection(
    config: ServerConfig,
    headers?: Record<string, string>,
  ): Promise<string> {
    this.ensureCapacity();

    const sessionId = generateSessionId();
    const backingTransport = await this.transportFactory.createTransport(
      config,
      headers,
    );

    const status: ConnectionStatus = {
      id: sessionId,
      status: "connected",
      lastActivity: new Date(),
      errorCount: 0,
    };

    const record: ConnectionRecord = {
      sessionId,
      config,
      backingTransport,
      status,
    };

    this.connections.set(sessionId, record);
    this.setupLifecycle(sessionId, record);
    this.emit("connect", sessionId);
    return sessionId;
  }

  async createSSEConnection(
    config: ServerConfig,
    response: any,
    headers?: Record<string, string>,
  ): Promise<{ sessionId: string; webAppTransport: SSEServerTransport }>
  {
    this.ensureCapacity();

    const webAppTransport = new SSEServerTransport("/message", response);
    const sessionId = webAppTransport.sessionId;

    const backingTransport = await this.transportFactory.createTransport(
      config,
      headers,
    );

    await webAppTransport.start();

    mcpProxy({
      transportToClient: webAppTransport,
      transportToServer: backingTransport,
    });

    const status: ConnectionStatus = {
      id: sessionId,
      status: "connected",
      lastActivity: new Date(),
      errorCount: 0,
    };

    const record: ConnectionRecord = {
      sessionId,
      config,
      backingTransport,
      webAppTransport,
      status,
    };

    this.connections.set(sessionId, record);
    this.setupLifecycle(sessionId, record);
    this.emit("connect", sessionId);

    return { sessionId, webAppTransport };
  }

  async createStreamableHTTPConnection(
    config: ServerConfig,
    headers?: Record<string, string>,
  ): Promise<{ webAppTransport: StreamableHTTPServerTransport }>
  {
    const backingTransport = await this.transportFactory.createTransport(
      config,
      headers,
    );

    const webAppTransport = new StreamableHTTPServerTransport({
      sessionIdGenerator: generateSessionId,
      onsessioninitialized: (sessionId: string) => {
        if (this.connections.size >= this.maxConnections) {
          backingTransport.close().catch(() => {});
          webAppTransport.close().catch(() => {});
          return;
        }

        const status: ConnectionStatus = {
          id: sessionId,
          status: "connected",
          lastActivity: new Date(),
          errorCount: 0,
        };

        const record: ConnectionRecord = {
          sessionId,
          config,
          backingTransport,
          webAppTransport,
          status,
        };

        mcpProxy({
          transportToClient: webAppTransport,
          transportToServer: backingTransport,
        });

        this.connections.set(sessionId, record);
        this.setupLifecycle(sessionId, record);
        this.emit("connect", sessionId);
      },
    });

    await webAppTransport.start();
    return { webAppTransport };
  }

  async closeConnection(sessionId: string): Promise<void> {
    const record = this.connections.get(sessionId);
    if (!record) {
      return;
    }
    this.connections.delete(sessionId);
    record.backingTransport.close().catch(() => {});
    record.webAppTransport?.close().catch(() => {});
    this.emit("disconnect", sessionId);
  }

  private ensureCapacity() {
    if (this.connections.size >= this.maxConnections) {
      throw new Error("Maximum connections reached");
    }
  }

  private setupLifecycle(sessionId: string, record: ConnectionRecord) {
    const cleanup = () => {
      if (this.connections.has(sessionId)) {
        this.connections.delete(sessionId);
        this.emit("disconnect", sessionId);
      }
    };

    const updateActivity = () => {
      record.status.lastActivity = new Date();
    };

    const wrapTransport = (transport: Transport | undefined) => {
      if (!transport) return;

      const prevMessage = transport.onmessage;
      transport.onmessage = (msg) => {
        updateActivity();
        if (prevMessage) {
          prevMessage(msg);
        }
      };

      const prevClose = transport.onclose;
      transport.onclose = () => {
        record.status.status = "disconnected";
        updateActivity();
        if (prevClose) {
          prevClose();
        }
        cleanup();
      };

      const prevError = transport.onerror;
      transport.onerror = (err) => {
        record.status.status = "error";
        record.status.errorCount++;
        updateActivity();
        this.emit("error", err, sessionId);
        if (prevError) {
          prevError(err);
        }
      };
    };

    wrapTransport(record.backingTransport);
    wrapTransport(record.webAppTransport);
  }
}

export default MCPProxyService;
