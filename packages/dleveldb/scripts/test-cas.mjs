/**
 * 条件写入测试：三个进程组成环，N=3、W=2。
 * 不存在才写、按版本写、旧版本被拒；三台并发加一不丢更新；主节点挂掉时条件写入拒绝而不是降级。
 *
 *   npm run build
 *   npm run test:cas
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';

const here = fileURLToPath(import.meta.url);
const root = path.join(path.dirname(here), '..');
const dist = path.join(root, 'dist', 'index.js');

function assert(cond, msg) {
  if (!cond) throw new Error(msg);
}

if (process.argv.includes('--serve')) {
  const { DLevelDB, loadConfig, listenDLevelDB } = await import(pathToFileURL(dist).href);
  const cfg = loadConfig();
  const db = await DLevelDB.open(cfg);
  const server = await listenDLevelDB(db);
  process.on('SIGTERM', async () => {
    await new Promise((resolve) => server.close(() => resolve()));
    await db.close();
    process.exit(0);
  });
  process.send?.({ ready: true });
} else {
  await runHarness();
}

async function runHarness() {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-cas-'));
  const nodes = [
    { nodeId: 'nodeA', port: 19021, dataDir: path.join(base, 'A'), peers: '' },
    { nodeId: 'nodeB', port: 19022, dataDir: path.join(base, 'B'), peers: '127.0.0.1:19021' },
    { nodeId: 'nodeC', port: 19023, dataDir: path.join(base, 'C'), peers: '127.0.0.1:19021' },
  ];
  const children = [];
  try {
    for (const n of nodes) children.push(await startNode(n));
    await waitForRing(nodes, 3);

    const key = 'member/$version';
    const first = await putIf(nodes[0], key, '1', { absent: true });
    assert(first.status === 200, `absent write should pass, got ${first.status}`);
    const again = await putIf(nodes[1], key, '1', { absent: true });
    assert(again.status === 412, `second absent write should be refused, got ${again.status}`);

    const seen = await get(nodes[2], key);
    assert(seen.body === '1' && seen.version, 'every node reads the value and its version');
    const next = await putIf(nodes[2], key, '2', { version: seen.version });
    assert(next.status === 200, `write with current version should pass, got ${next.status}`);
    const stale = await putIf(nodes[1], key, '3', { version: seen.version });
    assert(stale.status === 412, `write with old version should be refused, got ${stale.status}`);

    const counter = 'member/$counter';
    const views = await Promise.all(nodes.map(async (n) => (await (await fetch(`http://127.0.0.1:${n.port}/_dleveldb/cluster/lookup?key=${encodeURIComponent(counter)}`)).json()).primary?.nodeId));
    assert(new Set(views).size === 1 && views[0], `nodes disagree on primary: ${views.join(',')}`);
    await putIf(nodes[0], counter, '0', { absent: true });
    await Promise.all(Array.from({ length: 30 }, (_, i) => increment(nodes[i % 3], counter)));
    const total = await get(nodes[1], counter);
    assert(total.body === '30', `30 concurrent increments should give 30, got ${total.body}`);

    const lookup = await (await fetch(`http://127.0.0.1:19021/_dleveldb/cluster/lookup?key=${encodeURIComponent(key)}`)).json();
    const primary = nodes.find((n) => n.nodeId === lookup.primary?.nodeId);
    const survivor = nodes.find((n) => n !== primary);
    await stopNode(children, primary.nodeId);
    const current = await get(survivor, key);
    const down = await putIf(survivor, key, '9', { version: current.version });
    assert(down.status === 503, `conditional write must not fall back while the primary is down, got ${down.status}`);

    console.log('ok cas');
  } catch (err) {
    console.error(err);
    process.exitCode = 1;
  } finally {
    for (const child of children) {
      if (child.proc.exitCode === null && child.proc.signalCode === null) child.proc.kill('SIGTERM');
    }
    await sleep(300);
  }
}

async function increment(node, key) {
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const cur = await get(node, key);
    const res = await putIf(node, key, String(Number(cur.body) + 1), { version: cur.version });
    if (res.status === 200) return;
    if (res.status !== 412) throw new Error(`increment ${res.status} ${res.body}`);
    await sleep(Math.random() * 20);
  }
  throw new Error('increment never won');
}

async function putIf(node, key, value, cond) {
  const headers = { 'content-type': 'application/octet-stream', 'x-dleveldb-key': encodeURIComponent(key) };
  if (cond.absent) headers['x-dleveldb-if-none-match'] = '*';
  if (cond.version) headers['x-dleveldb-if-match'] = cond.version;
  const res = await fetch(`http://127.0.0.1:${node.port}/_dleveldb/kv/put-if`, { method: 'POST', headers, body: value });
  return { status: res.status, body: await res.text() };
}

async function get(node, key) {
  const res = await fetch(`http://127.0.0.1:${node.port}/_dleveldb/kv/get?key=${encodeURIComponent(key)}`);
  if (res.status === 404) return { body: null, version: null };
  return { body: await res.text(), version: res.headers.get('x-dleveldb-version') };
}

function startNode(n) {
  return new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, [here, '--serve'], {
      env: {
        ...process.env,
        DLEVELDB_DATA_DIR: n.dataDir,
        DLEVELDB_NODE_ID: n.nodeId,
        DLEVELDB_ADVERTISE_ADDR: `127.0.0.1:${n.port}`,
        DLEVELDB_PORT: String(n.port),
        DLEVELDB_PEERS: n.peers,
        DLEVELDB_VNODES: '1',
        DLEVELDB_REPLICAS: '3',
        DLEVELDB_WRITE_QUORUM: '2',
        DLEVELDB_SYNC: 'true',
        DLEVELDB_STABILIZE_INTERVAL_MS: '200',
      },
      stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
    });
    const timer = setTimeout(() => reject(new Error(`timeout starting ${n.nodeId}`)), 15000);
    proc.on('message', (msg) => {
      if (msg?.ready) {
        clearTimeout(timer);
        resolve({ ...n, proc });
      }
    });
  });
}

async function stopNode(children, nodeId) {
  const child = children.find((c) => c.nodeId === nodeId);
  child.proc.kill('SIGTERM');
  await new Promise((resolve) => child.proc.once('exit', resolve));
  await sleep(500);
}

async function waitForRing(nodes, physical) {
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) {
    try {
      const statuses = await Promise.all(nodes.map(async (n) => (await fetch(`http://127.0.0.1:${n.port}/_dleveldb/cluster`)).json()));
      if (statuses.every((s) => s.physicalNodes >= physical && s.effectiveReplicas === physical)) return;
    } catch {
      // still joining
    }
    await sleep(200);
  }
  throw new Error('timeout waiting for ring membership');
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
