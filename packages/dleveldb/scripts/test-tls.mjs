/**
 * 双向 TLS：两个节点组成环，跨节点读写正常；明文请求和不带客户端证书的请求都被拒绝。
 * 证书用 openssl 现场生成（P-256）。
 *
 *   npm run build
 *   bun scripts/test-tls.mjs
 */
import { execFileSync, spawn } from 'node:child_process';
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
  const db = await DLevelDB.open(loadConfig());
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

function openssl(...args) {
  execFileSync('openssl', args, { stdio: 'ignore' });
}

function makeCerts(dir) {
  const ext = path.join(dir, 'leaf.ext');
  fs.writeFileSync(ext, 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n');
  openssl('ecparam', '-name', 'prime256v1', '-genkey', '-noout', '-out', path.join(dir, 'ca.key'));
  openssl('req', '-x509', '-new', '-key', path.join(dir, 'ca.key'), '-subj', '/CN=test-ca', '-days', '2', '-out', path.join(dir, 'ca.crt'));
  for (const name of ['a', 'b', 'evil']) {
    openssl('ecparam', '-name', 'prime256v1', '-genkey', '-noout', '-out', path.join(dir, `${name}.key`));
    openssl('req', '-new', '-key', path.join(dir, `${name}.key`), '-subj', `/CN=${name}`, '-out', path.join(dir, `${name}.csr`));
  }
  for (const name of ['a', 'b']) {
    openssl('x509', '-req', '-in', path.join(dir, `${name}.csr`), '-CA', path.join(dir, 'ca.crt'), '-CAkey', path.join(dir, 'ca.key'), '-CAcreateserial', '-days', '2', '-extfile', ext, '-out', path.join(dir, `${name}.crt`));
  }
  // 别的 CA 签的证书。
  openssl('x509', '-req', '-in', path.join(dir, 'evil.csr'), '-signkey', path.join(dir, 'evil.key'), '-days', '2', '-extfile', ext, '-out', path.join(dir, 'evil.crt'));
}

async function runHarness() {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), 'dleveldb-tls-'));
  makeCerts(base);
  const tls = (name) => ({ cert: fs.readFileSync(path.join(base, `${name}.crt`), 'utf8'), key: fs.readFileSync(path.join(base, `${name}.key`), 'utf8'), ca: fs.readFileSync(path.join(base, 'ca.crt'), 'utf8') });
  const nodes = [
    { nodeId: 'nodeA', port: 19041, cert: 'a', peers: '' },
    { nodeId: 'nodeB', port: 19042, cert: 'b', peers: '127.0.0.1:19041' },
  ];
  const children = [];
  try {
    for (const n of nodes) children.push(await startNode(base, n));
    const a = tls('a');
    const deadline = Date.now() + 20000;
    let ring = 0;
    while (Date.now() < deadline && ring < 2) {
      try {
        const res = await fetch('https://127.0.0.1:19042/_dleveldb/cluster', { tls: a });
        ring = (await res.json()).physicalNodes ?? 0;
      } catch {
        // 还在起
      }
      if (ring < 2) await new Promise((r) => setTimeout(r, 200));
    }
    assert(ring === 2, `ring over TLS should have 2 nodes, got ${ring}`);

    const put = await fetch('https://127.0.0.1:19041/_dleveldb/kv/put', { method: 'POST', headers: { 'x-dleveldb-key': 'k1' }, body: 'v1', tls: a });
    assert(put.status === 200, `put over TLS should pass, got ${put.status}`);
    const got = await fetch('https://127.0.0.1:19042/_dleveldb/kv/get?key=k1', { tls: a });
    assert(got.status === 200 && (await got.text()) === 'v1', 'read from the other node over TLS');

    let plain = 'accepted';
    try {
      await fetch('http://127.0.0.1:19041/_dleveldb/cluster');
    } catch {
      plain = 'rejected';
    }
    assert(plain === 'rejected', 'plain HTTP must be rejected');
    let noCert = 'accepted';
    try {
      await fetch('https://127.0.0.1:19041/_dleveldb/cluster', { tls: { ca: a.ca } });
    } catch {
      noCert = 'rejected';
    }
    assert(noCert === 'rejected', 'a client without a certificate must be rejected');
    let foreign = 'accepted';
    try {
      await fetch('https://127.0.0.1:19041/_dleveldb/cluster', { tls: { ...tls('evil'), ca: a.ca } });
    } catch {
      foreign = 'rejected';
    }
    assert(foreign === 'rejected', 'a certificate from another CA must be rejected');
    console.log('ok tls');
  } catch (err) {
    console.error(err);
    process.exitCode = 1;
  } finally {
    for (const child of children) child.proc.kill('SIGTERM');
    await new Promise((r) => setTimeout(r, 300));
  }
}

function startNode(base, n) {
  return new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, [here, '--serve'], {
      env: {
        ...process.env,
        DLEVELDB_DATA_DIR: path.join(base, n.nodeId),
        DLEVELDB_NODE_ID: n.nodeId,
        DLEVELDB_ADVERTISE_ADDR: `127.0.0.1:${n.port}`,
        DLEVELDB_PORT: String(n.port),
        DLEVELDB_PEERS: n.peers,
        DLEVELDB_VNODES: '1',
        DLEVELDB_REPLICAS: '2',
        DLEVELDB_STABILIZE_INTERVAL_MS: '200',
        DLEVELDB_TLS_CERT: path.join(base, `${n.cert}.crt`),
        DLEVELDB_TLS_KEY: path.join(base, `${n.cert}.key`),
        DLEVELDB_TLS_CA: path.join(base, 'ca.crt'),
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
