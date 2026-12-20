#!/usr/bin/env node
import { DLevelDB, loadConfig, listenDLevelDB } from './index.js';

const config = loadConfig();
const db = await DLevelDB.open(config);
const server = await listenDLevelDB(db);
console.log(`dleveldb ${config.nodeId} listening on ${config.advertiseAddr} (${config.dataDir})`);

const shutdown = async () => {
  await leaveRing(db, config);
  await new Promise<void>((resolve) => server.close(() => resolve()));
  await db.close();
  process.exit(0);
};

async function leaveRing(db: DLevelDB, config: { nodeId: string; advertiseAddr: string; tls?: { cert: string; key: string; ca: string } }): Promise<void> {
  const scheme = config.tls ? 'https' : 'http';
  await Promise.all(db.ring.physicalAddresses().filter((addr) => addr !== config.advertiseAddr).map(async (addr) => {
    try {
      await fetch(`${scheme}://${addr}/_dleveldb/chord/leave`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ nodeId: config.nodeId }),
        signal: AbortSignal.timeout(1500),
        ...(config.tls ? { tls: config.tls } : {}),
      } as RequestInit);
    } catch {
      // 对端已经不在，环上其余机器会在下次稳定时发现。
    }
  }));
}
process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());
