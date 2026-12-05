const NAME = /^[a-z0-9](?:[a-z0-9-]{0,62})$/;

/** 未指定时不划分命名空间，键保持原样。 */
export function namespaceName(raw: string | undefined | null): string {
  const name = (raw ?? '').trim();
  if (!name) return '';
  if (!NAME.test(name)) {
    throw new Error('namespace 只允许小写字母、数字和连字符');
  }
  return name;
}

export function scopeKey(namespace: string, key: string): string {
  if (!namespace) return key;
  return `${namespace}/${key.replace(/^\/+/, '')}`;
}

export function unscopeKey(namespace: string, key: string): string {
  if (!namespace) return key;
  const prefix = `${namespace}/`;
  return key.startsWith(prefix) ? key.slice(prefix.length) : key;
}
