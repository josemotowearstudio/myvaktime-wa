import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import type { HostStoreCallbacks } from "@oxidezap/baileyrs/host";
// Kütüphanenin kendi atomik yardımcıları (memory store ile aynı satır anahtarı biçimi)
import { atomicCallbacks, rowKey, rowPrefix } from "@oxidezap/baileyrs/lib/Utils/atomic-store.js";

/**
 * WhatsApp oturum anahtarları (Signal/Noise, uygulama durumu) Durable Object'in SQLite deposunda AES-256-GCM ile şifreli.
 * SESSION_KEY yalnız Cloudflare gizli değişkeninde; depo tek başına okunursa anahtarlar çözülemez.
 * Kütüphanenin "atomik değişiklik" sözleşmesi DO'nun eşzamanlı KV + transactionSync ile karşılanır.
 */
const PREFIX = "s:";

export function sessionKey(hex: string): Buffer {
  if (!/^[0-9a-f]{64}$/i.test(hex)) throw new Error("SESSION_KEY 64 karakter hex olmalı (openssl rand -hex 32).");
  return Buffer.from(hex, "hex");
}

function seal(key: Buffer, value: Uint8Array): Uint8Array {
  const iv = randomBytes(12);
  const c = createCipheriv("aes-256-gcm", key, iv);
  const body = Buffer.concat([c.update(value), c.final()]);
  return new Uint8Array(Buffer.concat([iv, c.getAuthTag(), body]));
}

function unseal(key: Buffer, value: Uint8Array): Uint8Array {
  const buf = Buffer.from(value);
  const d = createDecipheriv("aes-256-gcm", key, buf.subarray(0, 12));
  d.setAuthTag(buf.subarray(12, 28));
  return new Uint8Array(Buffer.concat([d.update(buf.subarray(28)), d.final()]));
}

type Kv = { get<T>(k: string): T | undefined; put(k: string, v: unknown): void; delete(k: string): boolean; list<T>(o: { prefix: string }): Iterable<[string, T]> };

export function createEncryptedStore(storage: DurableObjectStorage, key: Buffer): HostStoreCallbacks {
  const kv = (storage as unknown as { kv: Kv }).kv;
  const read = (raw: string): Uint8Array | undefined => {
    const v = kv.get<Uint8Array>(PREFIX + raw);
    return v ? unseal(key, v) : undefined;
  };
  const write = (raw: string, value: Uint8Array | undefined) => {
    if (value === undefined) kv.delete(PREFIX + raw);
    else kv.put(PREFIX + raw, seal(key, value));
  };
  const atomic = atomicCallbacks(async (change: (rows: never) => void) => {
    storage.transactionSync(() => {
      const rows = {
        get: (raw: string) => read(raw),
        has: (raw: string) => read(raw) !== undefined,
        set(raw: string, value: Uint8Array) {
          write(raw, value);
          return rows;
        },
        delete(raw: string) {
          const existed = read(raw) !== undefined;
          write(raw, undefined);
          return existed;
        },
        deletePrefix(store: string, prefix: string) {
          for (const [full] of kv.list({ prefix: PREFIX + rowPrefix(store, prefix) })) kv.delete(full);
        },
      };
      change(rows as never);
    });
  });
  return {
    ...atomic,
    async get(store, k) {
      return read(rowKey(store, k)) ?? null;
    },
    async set(store, k, value) {
      write(rowKey(store, k), value);
    },
    async delete(store, k) {
      write(rowKey(store, k), undefined);
    },
  } as HostStoreCallbacks;
}

/** Oturumu (yalnız WhatsApp anahtarlarını) siler; ayarlar (webhook vb.) kalır. */
export function wipeSession(storage: DurableObjectStorage): void {
  const kv = (storage as unknown as { kv: Kv }).kv;
  storage.transactionSync(() => {
    for (const [full] of kv.list({ prefix: PREFIX })) kv.delete(full);
  });
}
