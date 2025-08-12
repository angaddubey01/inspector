import { EventEmitter } from "events";
import type { Response } from "express";

import { SSEServerTransport } from "@modelcontextprotocol/sdk/server/sse.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";

import mcpProxy from "../mcpProxy.js";
import { TransportFactory } from "./TransportFactory.js";
import {
  ConnectionStatus,
  MCPProxyOptions,
  ServerConfig,
} from "./types.js";
import { ConsoleLogger, generateSessionId } from "./utils.js";

interface Connection {
  sessionId: string;
  config: ServerConfig;
  backingTransport: Transport;
  webAppTransport: Transport;
  status: ConnectionStatus;
}

export class MCPProxyService extends EventEmitter {
  private connections: Map<string, Connection> = new Map();
  private transportFactory: TransportFactory;
  private logger: ConsoleLogger;
  private maxConnections: number;

  constructor(options: MCPProxyOptions = {}) {
    super();
    this.logger = (options.logger as ConsoleLogger) || new ConsoleLogger();
    this.transportFactory = new TransportFactory({ logger: this.logger });
    this.maxConnections = options.maxConnections ?? 100;
  }

  getConnectionStatus(sessionId: string): ConnectionStatus | undefined {
    return this.connections.get(sessionId)?.status;
  }

  getAllConnectionStatuses(): ConnectionStatus[] {
    return Array.from(this.connections.values()).map((c) => c.status);
  }

  async createConnection(
    config: ServerConfig,
    headers?: Record<string, string>,
  ): Promise<string> {
    this.ensureConnectionLimit();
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

    this.connections.set(sessionId, {
      sessionId,
      config,
      backingTransport,
      webAppTransport: backingTransport,
      status,
    });

    this.emit("connect", sessionId);
    return sessionId;
  }

  async createStreamableHTTPConnection(
    config: ServerConfig,
    headers?: Record<string, string>,
  ): Promise<{ webAppTransport: StreamableHTTPServerTransport }> {
    this.ensureConnectionLimit();
    const backingTransport = await this.transportFactory.createTransport(
      config,
      headers,
    );

    const webAppTransport = new StreamableHTTPServerTransport({
      sessionIdGenerator: generateSessionId,
      onsessioninitialized: (sessionId: string) => {
        this.registerConnection(sessionId, config, webAppTransport, backingTransport);
      },
    });

    await webAppTransport.start();

    mcpProxy({
      transportToClient: webAppTransport,
      transportToServer: backingTransport,
    });

    return { webAppTransport };
  }

  async createSSEConnection(
    config: ServerConfig,
    res: Response,
    headers?: Record<string, string>,
  ): Promise<{ sessionId: string; sseTransport: SSEServerTransport }> {
    this.ensureConnectionLimit();
    const backingTransport = await this.transportFactory.createTransport(
      config,
      headers,
    );

    const sseTransport = new SSEServerTransport("/message", res);
    const sessionId = sseTransport.sessionId;

    await sseTransport.start();

    this.registerConnection(
      sessionId,
      config,
      sseTransport,
      backingTransport,
    );

    mcpProxy({
      transportToClient: sseTransport,
      transportToServer: backingTransport,
    });

    return { sessionId, sseTransport };
  }

  async closeConnection(sessionId: string): Promise<void> {
    const connection = this.connections.get(sessionId);
    if (!connection) {
      return;
    }

    this.connections.delete(sessionId);
    try {
      await connection.webAppTransport.close();
    } catch {}
    try {
      await connection.backingTransport.close();
    } catch {}
  }

  private registerConnection(
    sessionId: string,
    config: ServerConfig,
    webAppTransport: Transport,
    backingTransport: Transport,
  ): void {
    const status: ConnectionStatus = {
      id: sessionId,
      status: "connected",
      lastActivity: new Date(),
      errorCount: 0,
    };

    const connection: Connection = {
      sessionId,
      config,
      webAppTransport,
      backingTransport,
      status,
    };

    this.connections.set(sessionId, connection);
    this.emit("connect", sessionId);

    const cleanup = () => {
      if (!this.connections.has(sessionId)) {
        return;
      }
      this.connections.delete(sessionId);
      status.status = "disconnected";
      status.lastActivity = new Date();
      this.emit("disconnect", sessionId);
    };

    const originalClientClose = webAppTransport.onclose;
    webAppTransport.onclose = () => {
      cleanup();
      originalClientClose === null || originalClientClose === void 0 ? void 0 : originalClientClose();
    };

    const originalServerClose = backingTransport.onclose;
    backingTransport.onclose = () => {
      cleanup();
      originalServerClose === null || originalServerClose === void 0 ? void 0 : originalServerClose();
    };

    const handleError = (error: Error) => {
      status.status = "error";
      status.lastActivity = new Date();
      status.errorCount++;
      this.emit("error", sessionId, error);
    };

    const originalClientError = webAppTransport.onerror;
    webAppTransport.onerror = (err) => {
      handleError(err);
      originalClientError === null || originalClientError === void 0 ? void 0 : originalClientError(err);
    };

    const originalServerError = backingTransport.onerror;
    backingTransport.onerror = (err) => {
      handleError(err);
      originalServerError === null || originalServerError === void 0 ? void 0 : originalServerError(err);
    };
  }

  private ensureConnectionLimit(): void {
    if (this.connections.size >= this.maxConnections) {
      throw new Error("Maximum connections exceeded");
    }
  }
}

export default MCPProxyService;

