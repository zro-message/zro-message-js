import {
  BrokerError,
  NotLeaderError,
  ZroClient,
  type CancelResult,
  type ClientOptions,
  type PublishOptions,
  type UpdateOptions,
  type UpdateResult,
} from "./client.js";
import { partitionForSubject, type TopologySnapshot } from "./proto.js";
import { UuidV7 } from "./uuidv7.js";

/**
 * Partition-aware smart 1-hop Multi-Raft client for Node.js and Bun.
 * Routes writes directly to the current partition leader and handles failover transparently.
 */
export class ZroClusterClient {
  private readonly seeds: string[];
  private readonly opts: ClientOptions;
  private readonly conns = new Map<string, ZroClient>();
  private topologySnapshot: TopologySnapshot;

  private constructor(seeds: string[], opts: ClientOptions, initialAddr: string, initialCli: ZroClient, topo: TopologySnapshot) {
    this.seeds = seeds;
    this.opts = opts;
    this.conns.set(initialAddr, initialCli);
    this.topologySnapshot = topo;
  }

  static async connect(seeds: string[], opts: ClientOptions = {}): Promise<ZroClusterClient> {
    if (seeds.length === 0) {
      throw new Error("zro: at least one seed address is required");
    }
    let lastErr: Error = new Error("zro: no seed nodes reachable");
    for (const seed of seeds) {
      try {
        const cli = await ZroClient.connect(seed, opts);
        const topo = await cli.clusterTopology();
        return new ZroClusterClient([...seeds], opts, seed, cli, topo);
      } catch (err) {
        lastErr = err instanceof Error ? err : new Error(String(err));
        if (err instanceof BrokerError && [400, 401, 403].includes(err.code)) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  topology(): TopologySnapshot {
    return this.topologySnapshot;
  }

  async refreshTopology(): Promise<TopologySnapshot> {
    const addrs = new Set<string>([
      ...this.topologySnapshot.nodes.map((n) => n.clientAddr),
      ...this.seeds,
    ]);
    let lastErr: Error = new Error("zro: failed to refresh cluster topology");
    for (const addr of addrs) {
      try {
        const cli = await this.getConn(addr);
        const topo = await cli.clusterTopology();
        this.topologySnapshot = topo;
        return topo;
      } catch (err) {
        lastErr = err instanceof Error ? err : new Error(String(err));
        this.dropConn(addr);
      }
    }
    throw lastErr;
  }

  async publishQuorum(
    subject: string,
    payload: Uint8Array | string,
    opts: PublishOptions = {},
  ): Promise<{ uuid: string; seq: number }> {
    const stableUuid = opts.uuid ?? UuidV7.now();
    return this.withLeaderRetry(subject, (cli) =>
      cli.publishQuorum(subject, payload, { ...opts, uuid: stableUuid }),
    );
  }

  async cancel(subject: string, uuid: string | UuidV7): Promise<CancelResult> {
    return this.withLeaderRetry(subject, (cli) => cli.cancel(subject, uuid));
  }

  async update(
    subject: string,
    uuid: string | UuidV7,
    opts: UpdateOptions,
  ): Promise<UpdateResult> {
    return this.withLeaderRetry(subject, (cli) => cli.update(subject, uuid, opts));
  }

  async close(): Promise<void> {
    const all = Array.from(this.conns.values());
    this.conns.clear();
    await Promise.all(all.map((c) => c.close()));
  }

  private leaderAddrFor(subject: string): string {
    const pid = partitionForSubject(subject, this.topologySnapshot.numPartitions);
    const part = this.topologySnapshot.partitions.find((p) => p.partitionId === pid);
    if (part && part.leaderId > 0) {
      const node = this.topologySnapshot.nodes.find((n) => n.nodeId === part.leaderId);
      if (node) return node.clientAddr;
    }
    return this.topologySnapshot.nodes[0]?.clientAddr ?? this.seeds[0];
  }

  private async getConn(addr: string): Promise<ZroClient> {
    const existing = this.conns.get(addr);
    if (existing && !existing.isClosed) return existing;
    const fresh = await ZroClient.connect(addr, this.opts);
    this.conns.set(addr, fresh);
    return fresh;
  }

  private dropConn(addr: string): void {
    const c = this.conns.get(addr);
    if (c) {
      this.conns.delete(addr);
      void c.close();
    }
  }

  private async withLeaderRetry<T>(subject: string, fn: (cli: ZroClient) => Promise<T>): Promise<T> {
    let targetAddr = this.leaderAddrFor(subject);
    let lastErr: Error = new Error("zro: quorum operation failed");

    for (let attempt = 0; attempt < 5; attempt++) {
      try {
        const cli = await this.getConn(targetAddr);
        return await fn(cli);
      } catch (err) {
        lastErr = err instanceof Error ? err : new Error(String(err));
        if (err instanceof BrokerError && [400, 401, 403, 404, 413, 422, 429].includes(err.code)) {
          throw err;
        }
        if (err instanceof NotLeaderError && err.leaderAddr) {
          targetAddr = err.leaderAddr;
          continue;
        }
        this.dropConn(targetAddr);
        try {
          await this.refreshTopology();
          targetAddr = this.leaderAddrFor(subject);
        } catch {
          // Retry with backoff
        }
        await new Promise((r) => setTimeout(r, 30 * (attempt + 1)));
      }
    }
    throw lastErr;
  }
}
