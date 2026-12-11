import { createClient } from "redis";

export class RedisClient {
  private client: ReturnType<typeof createClient> | null = null;
  private readonly broker: string;

  constructor(broker: string) {
    if (!broker.trim()) {
      throw new Error("Redis broker URL must not be empty");
    }

    this.broker = broker;
  }

  async connect(): Promise<void> {
    if (this.client?.isReady) {
      return;
    }

    if (!this.client || !this.client.isOpen) {
      this.client = createClient({
        url: this.broker,
      });

      this.client.on("error", (error: Error) => {
        console.error("Redis client error:", error.message);
      });
    }

    if (!this.client.isOpen) {
      await this.client.connect();
    }
  }

  async disconnect(): Promise<void> {
    if (this.client?.isOpen) {
      await this.client.close();
    }

    this.client = null;
  }

  getClient(): ReturnType<typeof createClient> {
    if (!this.client?.isReady) {
      throw new Error("Redis clinet is not connectd");
    }

    return this.client;
  }

  isConnected(): boolean {
    return this.client?.isReady ?? false;
  }

  async eval(script: string, keys: string[], args: string[]): Promise<unknown> {
    const client = this.getClient();
    
    return client.eval(script, {
      keys,
      arguments: args,
    });
  }
}
