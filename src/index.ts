import makeWASocket, { createAuthenticationState } from "@oxidezap/baileyrs/host";
import type { HostWASocket } from "@oxidezap/baileyrs/host";
import { initSync } from "@oxidezap/whatsapp-rust-bridge/host";
import { DurableObject } from "cloudflare:workers";
import QRCode from "qrcode-svg";
import wasm from "./bridge.wasm";
import { createEncryptedStore, sessionKey, wipeSession } from "./store";

/**
 * MyVaktime WhatsApp bağlantı servisi (Cloudflare Worker + Durable Object, ek sunucu yok).
 * Her WhatsApp numarası (işletme/şube) ayrı bir Durable Object: oturum anahtarları onun SQLite deposunda şifreli.
 * Dış API, MyVaktime'ın zaten konuştuğu Evolution API uçlarının alt kümesidir (apikey başlığı, aynı yollar ve webhook biçimi).
 *
 * Bağlantı modeli (WA_MODE):
 *  - ondemand: mesaj gönderirken açılır; POLL_MINUTES'te bir STAY_SECONDS kadar açılıp gelen cevapları toplar, sonra kapanır.
 *  - always: bağlantı sürekli açık tutulur (cevaplar anında; her numara ayda ~330.000 GB-s Durable Object süresi harcar).
 * "Bağlı" = numara eşleşmiş ve oturum geçerli (creds.registered); ondemand'da soket kapalıyken de "open" bildirilir.
 */

interface Env {
  WA: DurableObjectNamespace<WaSession>;
  API_KEY: string;
  SESSION_KEY: string;
  WA_MODE?: string;
  POLL_MINUTES?: string;
  STAY_SECONDS?: string;
}

let wasmReady = false;
const silent = { level: "silent", child: () => silent, trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {} };

type Meta = { webhook?: string; number?: string; createdAt?: number; profilePic?: string | null };
type Link = { registered: boolean; me: string | null; name: string | null };

const json = (data: unknown, status = 200) => Response.json(data, { status });

export class WaSession extends DurableObject<Env> {
  private sock?: HostWASocket;
  private live: "close" | "connecting" | "open" = "close";
  private qr: string | null = null;
  private pairingCode: string | null = null;
  private pairingFor: string | null = null;
  private pairingWaiters: Array<(code: string | null) => void> = [];
  private link: Link = { registered: false, me: null, name: null };
  private purposeClose = false;
  private opening?: Promise<void>;

  private get mode() {
    return this.env.WA_MODE === "always" ? "always" : "ondemand";
  }
  private get pollMs() {
    return Math.max(1, Number(this.env.POLL_MINUTES) || 5) * 60_000;
  }
  private get stayMs() {
    return Math.max(15, Number(this.env.STAY_SECONDS) || 45) * 1000;
  }

  private async meta(): Promise<Meta> {
    return (await this.ctx.storage.get<Meta>("m:meta")) ?? {};
  }
  private async setMeta(patch: Partial<Meta>) {
    await this.ctx.storage.put("m:meta", { ...(await this.meta()), ...patch });
  }

  private async hook(event: string, data: unknown) {
    const { webhook } = await this.meta();
    if (!webhook) return;
    await fetch(webhook, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ event, data }) }).catch(() => undefined);
  }

  private async loadLink(): Promise<Link> {
    if (!wasmReady) {
      initSync({ module: wasm });
      wasmReady = true;
    }
    const auth = await createAuthenticationState(createEncryptedStore(this.ctx.storage, sessionKey(this.env.SESSION_KEY)));
    this.link = { registered: Boolean(auth.creds.registered && auth.creds.me?.id), me: auth.creds.me?.id ?? null, name: auth.creds.me?.name ?? null };
    return this.link;
  }

  /** Soketi açar (kayıtlı oturumla ya da eşleştirme için yeni). */
  private openSocket(): Promise<void> {
    if (this.sock) return Promise.resolve();
    if (this.opening) return this.opening;
    this.opening = (async () => {
      if (!wasmReady) {
        initSync({ module: wasm });
        wasmReady = true;
      }
      const auth = await createAuthenticationState(createEncryptedStore(this.ctx.storage, sessionKey(this.env.SESSION_KEY)));
      const sock = makeWASocket({ auth, logger: silent as never, browser: ["Ubuntu", "Chrome", "22.04.4"] });
      this.sock = sock;
      this.live = "connecting";
      this.purposeClose = false;

      sock.ev.on("creds.update", () => {
        this.link = { registered: Boolean(auth.creds.registered && auth.creds.me?.id), me: auth.creds.me?.id ?? null, name: auth.creds.me?.name ?? null };
      });

      sock.ev.on("connection.update", async (update) => {
        const { connection, qr, lastDisconnect } = update as { connection?: string; qr?: string; lastDisconnect?: { error?: { output?: { statusCode?: number } } } };
        if (qr) {
          this.qr = qr;
          // Telefon numarasıyla eşleştirme: WhatsApp'a bağlanıldıktan sonra kod istenir; kullanıcı telefonunda girmedikçe bağlanmaz
          if (this.pairingFor && !this.pairingCode) {
            try {
              this.pairingCode = String(await (sock as unknown as { requestPairingCode: (n: string) => Promise<string> }).requestPairingCode(this.pairingFor));
            } catch {
              this.pairingCode = null;
            }
            this.pairingWaiters.splice(0).forEach((resolve) => resolve(this.pairingCode));
          }
        }
        if (connection === "open") {
          this.live = "open";
          this.qr = null;
          this.pairingCode = null;
          this.pairingFor = null;
          this.link = { registered: true, me: auth.creds.me?.id ?? this.link.me, name: auth.creds.me?.name ?? this.link.name };
          await this.hook("connection.update", { state: "open" });
          await this.schedule(this.mode === "always" ? 60_000 : this.stayMs);
        }
        if (connection === "close") {
          const code = lastDisconnect?.error?.output?.statusCode;
          this.sock = undefined;
          this.live = "close";
          if (code === 515) {
            // Eşleştirme sonrası WhatsApp yeniden başlatma ister: kayıtlı oturumla hemen tekrar bağlan
            await this.openSocket().catch(() => undefined);
            return;
          }
          if (code === 401 || code === 403) {
            // Telefon bağlantıyı kaldırdı (401) ya da hesap geçici kısıtlandı (403): MyVaktime'a gerçek kopma bildirilir
            if (code === 401) await this.wipeSession();
            this.link = { ...this.link, registered: code === 401 ? false : this.link.registered };
            await this.hook("connection.update", { state: "close", statusReason: code });
            return;
          }
          if (!this.purposeClose && this.link.registered) await this.schedule(30_000);
        }
      });

      sock.ev.on("messages.upsert", async (event) => {
        const { messages, type } = event as { messages: Array<Record<string, unknown>>; type: string };
        if (type !== "notify" && type !== "append") return;
        for (const msg of messages) {
          const key = msg.key as { id?: string; remoteJid?: string; remoteJidAlt?: string; fromMe?: boolean };
          if (!key || key.fromMe) continue;
          // Yeni WhatsApp kimlikleri (@lid) için telefon numaralı karşılık kullanılır
          const jid = key.remoteJid?.endsWith("@s.whatsapp.net") ? key.remoteJid : key.remoteJidAlt?.endsWith("@s.whatsapp.net") ? key.remoteJidAlt : null;
          if (!jid) continue;
          const ts = Number(msg.messageTimestamp ?? 0) * 1000;
          if (ts && ts < Date.now() - 86_400_000) continue;
          const content = (msg.message ?? {}) as { conversation?: string; extendedTextMessage?: { text?: string }; ephemeralMessage?: { message?: { conversation?: string; extendedTextMessage?: { text?: string } } }; buttonsResponseMessage?: { selectedButtonId?: string } };
          const inner = content.ephemeralMessage?.message ?? content;
          const text = inner.conversation ?? inner.extendedTextMessage?.text ?? content.buttonsResponseMessage?.selectedButtonId;
          if (!text) continue;
          await this.hook("messages.upsert", { key: { id: key.id, remoteJid: jid, fromMe: false }, pushName: msg.pushName ?? null, message: { conversation: text } });
        }
      });
    })().finally(() => {
      this.opening = undefined;
    });
    return this.opening;
  }

  private async closeSocket() {
    if (!this.sock) return;
    this.purposeClose = true;
    try {
      await this.sock.end(undefined);
    } catch {
      // zaten kapalı
    }
    this.sock = undefined;
    this.live = "close";
  }

  private async wipeSession() {
    wipeSession(this.ctx.storage);
    this.link = { registered: false, me: null, name: null };
  }

  private async schedule(ms: number) {
    const at = Date.now() + ms;
    const current = await this.ctx.storage.getAlarm();
    if (!current || current > at || current < Date.now()) await this.ctx.storage.setAlarm(at);
  }

  private async waitOpen(ms: number): Promise<boolean> {
    const until = Date.now() + ms;
    while (Date.now() < until) {
      if (this.live === "open") return true;
      if (!this.sock && !this.opening) return false;
      await new Promise((r) => setTimeout(r, 300));
    }
    return this.live === "open";
  }

  /** Zamanlayıcı: ondemand'da kısa açıp kapatır, always'te bağlantıyı ayakta tutar. */
  async alarm() {
    const link = this.link.registered ? this.link : await this.loadLink();
    // Eşleştirme beklerken (kayıtsız) 5 dakikadan uzun soket tutulmaz
    if (!link.registered) {
      await this.closeSocket();
      return;
    }
    if (this.mode === "always") {
      if (!this.sock) await this.openSocket().catch(() => undefined);
      await this.schedule(60_000);
      return;
    }
    if (this.sock && this.live === "open") {
      await this.closeSocket();
      await this.schedule(this.pollMs);
      return;
    }
    await this.openSocket().catch(() => undefined);
    await this.schedule(this.stayMs);
  }

  private async state(): Promise<"open" | "connecting" | "close"> {
    const link = this.link.registered ? this.link : await this.loadLink();
    if (link.registered) return "open";
    return this.sock ? "connecting" : "close";
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const op = url.pathname.slice(1);
    const body = request.method === "POST" ? ((await request.json().catch(() => ({}))) as Record<string, unknown>) : {};
    const created = (await this.meta()).createdAt;

    if (op === "create") {
      const webhook = (body.webhook as { url?: string } | undefined)?.url;
      await this.setMeta({ createdAt: created ?? Date.now(), webhook, number: typeof body.number === "string" ? body.number : undefined });
      return json({ instance: { instanceName: url.searchParams.get("name"), status: "created" } }, 201);
    }
    if (!created) return json({ error: "instance not found" }, 404);

    if (op === "webhook") {
      await this.setMeta({ webhook: (body.webhook as { url?: string } | undefined)?.url });
      return json({ ok: true });
    }
    if (op === "state") return json({ instance: { state: await this.state() } });

    if (op === "info") {
      const link = this.link.registered ? this.link : await this.loadLink();
      const meta = await this.meta();
      let pic = meta.profilePic ?? null;
      if (link.registered && pic === null && this.sock && this.live === "open" && link.me) {
        pic = (await Promise.race([
          (this.sock as unknown as { profilePictureUrl: (j: string, t: string) => Promise<string> }).profilePictureUrl(`${link.me.split(":")[0].split("@")[0]}@s.whatsapp.net`, "image").catch(() => ""),
          new Promise<string>((r) => setTimeout(() => r(""), 5000)),
        ])) || "";
        await this.setMeta({ profilePic: pic });
      }
      return json([{ name: url.searchParams.get("name"), connectionStatus: await this.state(), ownerJid: link.me || null, profileName: link.name || null, profilePicUrl: pic || null }]);
    }

    if (op === "connect") {
      if ((await this.state()) === "open") return json({ instance: { state: "open" } });
      const number = (url.searchParams.get("number") ?? "").replace(/\D/g, "");
      if (number && number !== this.pairingFor) {
        // Yeni numara için temiz başlangıç
        await this.closeSocket();
        this.pairingFor = number;
        this.pairingCode = null;
      }
      // MyVaktime en fazla 25 sn bekler; kod daha önce alındıysa hemen döner
      const waitCode = number
        ? this.pairingCode
          ? Promise.resolve(this.pairingCode)
          : new Promise<string | null>((resolve) => { this.pairingWaiters.push(resolve); setTimeout(() => resolve(this.pairingCode), 15_000); })
        : null;
      await this.openSocket();
      await this.schedule(5 * 60_000);
      const pairingCode = waitCode ? await waitCode : null;
      if (!number) {
        const until = Date.now() + 12_000;
        while (!this.qr && Date.now() < until && this.sock) await new Promise((r) => setTimeout(r, 300));
      }
      const base64 = this.qr ? `data:image/svg+xml;base64,${btoa(new QRCode({ content: this.qr, padding: 2, width: 256, height: 256, ecl: "M" }).svg())}` : null;
      return json({ pairingCode, code: this.qr, base64, count: 1 });
    }

    if (op === "restart") {
      await this.closeSocket();
      if ((await this.state()) === "open") await this.openSocket().catch(() => undefined);
      await this.schedule(this.stayMs);
      return json({ instance: { state: await this.state() } });
    }

    if (op === "logout") {
      if (this.sock) await this.sock.logout().catch(() => undefined);
      await this.closeSocket();
      await this.wipeSession();
      return json({ ok: true });
    }

    if (op === "delete") {
      await this.closeSocket();
      await this.ctx.storage.deleteAlarm();
      await this.ctx.storage.deleteAll();
      this.link = { registered: false, me: null, name: null };
      return json({ ok: true });
    }

    if (op === "send") {
      const number = String(body.number ?? "").replace(/\D/g, "");
      const text = String(body.text ?? "");
      if (number.length < 10 || !text) return json({ error: "number ve text gerekli" }, 400);
      if ((await this.state()) !== "open") return json({ error: "WhatsApp numarası bağlı değil" }, 400);
      await this.openSocket();
      if (!(await this.waitOpen(25_000))) return json({ error: "WhatsApp'a şu an bağlanılamadı; birazdan tekrar denenecek" }, 503);
      const sent = (await this.sock!.sendMessage(`${number}@s.whatsapp.net`, { text })) as { key?: { id?: string } } | undefined;
      await this.schedule(this.mode === "always" ? 60_000 : this.stayMs);
      return json({ key: { id: sent?.key?.id ?? null } }, 201);
    }

    return json({ error: "unknown" }, 404);
  }
}

const NAME = /^[a-zA-Z0-9]{3,64}$/;

/** Evolution uyumlu yönlendirme: /instance/... ve /message/sendText/... → ilgili numaranın Durable Object'i. */
export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/" || url.pathname === "/health") return json({ ok: true, service: "myvaktime-wa", mode: env.WA_MODE ?? "ondemand" });
    if (!env.API_KEY || !env.SESSION_KEY) return json({ error: "API_KEY / SESSION_KEY tanımlı değil" }, 503);
    const given = request.headers.get("apikey") ?? "";
    if (given.length !== env.API_KEY.length || !crypto.subtle.timingSafeEqual(new TextEncoder().encode(given), new TextEncoder().encode(env.API_KEY))) {
      return json({ error: "unauthorized" }, 401);
    }

    const parts = url.pathname.split("/").filter(Boolean);
    let op = "";
    let name = parts[2] ?? "";
    const forward: BodyInit | null = request.method === "POST" ? await request.text() : null;

    if (parts[0] === "instance" && parts[1] === "create") {
      const body = JSON.parse((forward as string) || "{}") as { instanceName?: string };
      name = body.instanceName ?? "";
      op = "create";
    } else if (parts[0] === "instance" && parts[1] === "fetchInstances") {
      name = url.searchParams.get("instanceName") ?? "";
      op = "info";
    } else if (parts[0] === "instance") {
      op = { connectionState: "state", connect: "connect", restart: "restart", logout: "logout", delete: "delete" }[parts[1]] ?? "";
    } else if (parts[0] === "webhook" && parts[1] === "set") op = "webhook";
    else if (parts[0] === "message" && parts[1] === "sendText") op = "send";

    // Bağlantı testi (MyVaktime Ayarlar): anahtar doğruysa boş liste
    if (op === "info" && !name) return json([]);
    if (!op || !NAME.test(name)) return json({ error: "not found" }, 404);
    const stub = env.WA.get(env.WA.idFromName(name));
    const target = new URL(`https://wa/${op}`);
    url.searchParams.forEach((v, k) => target.searchParams.set(k, v));
    target.searchParams.set("name", name);
    return stub.fetch(target.toString(), { method: forward !== null ? "POST" : "GET", body: forward, headers: { "content-type": "application/json" } });
  },
} satisfies ExportedHandler<Env>;
