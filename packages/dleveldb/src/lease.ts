/**
 * 单键 failover 租约：primary 不可达时，只有一个存活的偏好节点能当协调器。
 * 租约到期即释放，避免旧协调器长期垄断。
 */
export interface Lease {
  key: string;
  holder: string;
  /** 到期时间（epoch ms）。 */
  expiresAt: number;
  token: string;
}

export interface GrantResult {
  granted: boolean;
  lease: Lease;
}

export class LeaseTable {
  private readonly leases = new Map<string, Lease>();

  /** now + duration 之后到期；同一 holder 可续租。 */
  grant(key: string, holder: string, durationMs: number, token: string, now = Date.now()): GrantResult {
    const current = this.get(key, now);
    const lease: Lease = { key, holder, expiresAt: now + Math.max(1, durationMs), token };
    if (current && current.holder !== holder) {
      return { granted: false, lease: current };
    }
    this.leases.set(key, lease);
    return { granted: true, lease };
  }

  /** 未持有该键、且租约仍有效时返回 true。 */
  heldByOther(key: string, holder: string, now = Date.now()): boolean {
    const current = this.get(key, now);
    return !!current && current.holder !== holder;
  }

  get(key: string, now = Date.now()): Lease | null {
    const lease = this.leases.get(key);
    if (!lease) {
      return null;
    }
    if (lease.expiresAt <= now) {
      this.leases.delete(key);
      return null;
    }
    return lease;
  }

  release(key: string, holder: string): void {
    const lease = this.leases.get(key);
    if (lease?.holder === holder) {
      this.leases.delete(key);
    }
  }

  /** 清掉已过期的条目，稳定周期里顺手调用。 */
  sweep(now = Date.now()): number {
    let removed = 0;
    for (const [key, lease] of this.leases) {
      if (lease.expiresAt <= now) {
        this.leases.delete(key);
        removed += 1;
      }
    }
    return removed;
  }

  size(): number {
    return this.leases.size;
  }
}
