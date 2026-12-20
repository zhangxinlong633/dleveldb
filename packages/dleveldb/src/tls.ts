import fs from 'node:fs';

/** 节点之间双向 TLS 用的证书、私钥和信任的 CA（都是 PEM 内容）。 */
export type TlsMaterial = { cert: string; key: string; ca: string };

/**
 * 三个文件路径要么都配、要么都不配。都配了就只收持本集群 CA 所签证书的连接，
 * 本机发出的请求也带上自己的证书。
 */
export function loadTls(env: NodeJS.ProcessEnv, prefix = 'DLEVELDB'): TlsMaterial | undefined {
  const paths = {
    cert: env[`${prefix}_TLS_CERT`]?.trim(),
    key: env[`${prefix}_TLS_KEY`]?.trim(),
    ca: env[`${prefix}_TLS_CA`]?.trim(),
  };
  const given = Object.values(paths).filter(Boolean).length;
  if (given === 0) {
    return undefined;
  }
  if (given !== 3) {
    throw new Error(`${prefix}_TLS_CERT、${prefix}_TLS_KEY、${prefix}_TLS_CA 要一起配`);
  }
  return {
    cert: fs.readFileSync(paths.cert!, 'utf8'),
    key: fs.readFileSync(paths.key!, 'utf8'),
    ca: fs.readFileSync(paths.ca!, 'utf8'),
  };
}

/** 服务端：要求并校验客户端证书。 */
export function serverOptions(tls: TlsMaterial) {
  return { cert: tls.cert, key: tls.key, ca: tls.ca, requestCert: true, rejectUnauthorized: true, minVersion: 'TLSv1.2' as const };
}
