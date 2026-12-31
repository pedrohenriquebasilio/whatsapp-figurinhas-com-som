/**
 * Transporte pela API da GoZap (`TRANSPORTE=gozap`): o número do bot fica na GoZap e o bot só conversa com ela
 * por HTTP, sem abrir socket do WhatsApp (Baileys).
 *
 * - Entrada: `GET /sse` (Server-Sent Events), reconectando sozinho; ao conectar, `POST /message/find` traz o que
 *   chegou durante a queda. Cada mensagem vira um WAMessage "sintético", para o resto do bot funcionar igual.
 * - Saída: `/send/text`, `/message/react`, `/send/sticker` e `/message/download`.
 *
 * O token vai só no header `token` e nunca aparece em mensagens de erro nem no log.
 */
import type { proto, WAMessage } from '@whiskeysockets/baileys';
import { readJson, writeJson } from './allowlist.js';

/** A GoZap recorta toda figurinha animada (com ou sem som) em no máximo 5 segundos. */
export const GOZAP_STICKER_SECONDS = 5;
/** Sem nenhum byte (nem o `: ping`) por esse tempo, o stream é dado como morto e reaberto. */
const STALE_MS = 3 * 60_000;
/** Token recusado (401): espera bem mais antes de tentar de novo, para não martelar a API. */
const AUTH_RETRY_MS = 5 * 60_000;
const MAX_BACKOFF_MS = 60_000;
/** Busca de recuperação: até 10 páginas de 100 mensagens. */
const FIND_PAGE = 100;
const FIND_MAX_PAGES = 10;

/** Erros de conexão em que o pedido com certeza não chegou à GoZap (dá para repetir sem duplicar). */
const NOT_SENT_CODES = new Set(['ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN', 'ENETUNREACH', 'EHOSTUNREACH', 'UND_ERR_CONNECT_TIMEOUT']);

/**
 * Falha numa chamada à GoZap.
 * - `retryable`: nada foi feito e pode dar certo mais tarde (instância desconectada, sem rede, token recusado).
 * - `ambiguous`: sem resposta clara (tempo esgotado, conexão caiu no meio, 502/504): o envio PODE ter saído,
 *   então não deve ser repetido às cegas.
 */
export class GozapError extends Error {
  readonly status?: number;
  readonly code?: string;
  readonly retryable: boolean;
  readonly ambiguous: boolean;
  constructor(message: string, options: { status?: number; code?: string; retryable?: boolean; ambiguous?: boolean; cause?: unknown } = {}) {
    super(message, { cause: options.cause });
    this.name = 'GozapError';
    this.status = options.status;
    this.code = options.code;
    this.retryable = !!options.retryable;
    this.ambiguous = !!options.ambiguous;
  }
}

const wait = (ms: number, signal?: AbortSignal) => new Promise<void>(resolve => {
  const timer = setTimeout(resolve, ms);
  signal?.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
});

function systemCodes(error: unknown): string[] {
  const codes: string[] = [];
  for (let e = error as { code?: unknown; cause?: unknown } | undefined, depth = 0; e && depth < 4; e = e.cause as typeof e, depth++)
    if (typeof e.code === 'string') codes.push(e.code);
  return codes;
}

/** Resposta de erro da GoZap → GozapError com a classificação de "pode repetir" / "pode ter saído". */
async function responseError(path: string, response: Response): Promise<GozapError> {
  const data = await response.json().catch(() => ({})) as { error?: unknown; message?: unknown; code?: unknown };
  const status = response.status;
  const code = typeof data.code === 'string' ? data.code : undefined;
  const detail = String(data.error ?? data.message ?? response.statusText ?? '').slice(0, 300);
  const disconnected = /disconnect|not connected|offline|desconect|not logged|sincroniz|syncing/i.test(detail);
  return new GozapError(`GoZap ${path} respondeu ${status}${code ? ` (${code})` : ''}${detail ? `: ${detail}` : ''}`, {
    status, code,
    retryable: status === 401 || status === 503 || (status === 429 && code !== 'cold_chat_restricted')
      || (status === 409 && code === 'media_expired_retry_requested') || (status >= 500 && disconnected),
    ambiguous: status === 502 || status === 504,
  });
}

// ---------------------------------------------------------------- mensagens

type Party = { jid?: string; lid?: string; name?: string };
type AnyRecord = Record<string, unknown>;
type MediaInfo = { kind: 'video' | 'image' | 'document'; mime: string; size: number; gif: boolean };

/** Mensagem da GoZap já normalizada (aceita o formato do /message/find e o payload v2). */
export type GozapMessage = {
  id: string;
  chat: string;
  isGroup: boolean;
  fromMe: boolean;
  /** Telefone (`@s.whatsapp.net`) e @lid de quem mandou, quando a GoZap informa. */
  senderPn?: string;
  senderLid?: string;
  senderName?: string;
  /** Nome do grupo (payload v2). */
  chatName?: string;
  /** Quando foi enviada (ms). */
  timestamp: number;
  type: string;
  text: string;
  media?: MediaInfo;
  quoted?: { id: string; type: string; text: string; participant?: string; media?: MediaInfo };
};

const str = (value: unknown) => typeof value === 'string' ? value : '';
const obj = (value: unknown) => value && typeof value === 'object' && !Array.isArray(value) ? value as AnyRecord : undefined;
const num = (value: unknown) => { const n = Number(value); return Number.isFinite(n) ? n : 0; };

/** "VideoMessage" / "videoMessage" / "video" → "video"; texto puro vira "text". */
function normalizeType(raw: string): string {
  const type = raw.toLowerCase().replace(/message$/, '');
  return ['conversation', 'extendedtext', 'chat'].includes(type) ? 'text' : type;
}

/** Bloco de mídia do `content` (proto em JSON): videoMessage, imageMessage ou documentMessage. */
function contentMedia(content: AnyRecord | undefined): { media?: MediaInfo; caption: string; context?: AnyRecord } {
  for (const [key, kind] of [['videoMessage', 'video'], ['imageMessage', 'image'], ['documentMessage', 'document']] as const) {
    const block = obj(content?.[key]);
    if (block) return {
      media: { kind, mime: str(block.mimetype), size: num(block.fileLength), gif: !!block.gifPlayback },
      caption: str(block.caption), context: obj(block.contextInfo),
    };
  }
  const extended = obj(content?.extendedTextMessage);
  return { caption: str(content?.conversation) || str(extended?.text), context: obj(extended?.contextInfo) };
}

function mediaFromType(type: string, mime: string, size: number, gif: boolean): MediaInfo | undefined {
  if (type === 'video' || type === 'gif' || type === 'ptv') return { kind: 'video', mime: mime || 'video/mp4', size, gif: gif || type === 'gif' };
  if (type === 'image') return { kind: 'image', mime: mime || 'image/jpeg', size, gif: false };
  if (type === 'document') return { kind: 'document', mime, size, gif: false };
  return undefined;
}

/** Converte um objeto de mensagem da GoZap (qualquer um dos formatos) para o formato interno. */
export function normalizeMessage(raw: AnyRecord): GozapMessage | undefined {
  const out = obj(raw.out) as Party | undefined;
  const participant = obj(raw.participant) as Party | undefined;
  // O /message/find tem "id" (do banco) e "messageid" (do WhatsApp); o v2 só "id" (do WhatsApp).
  const id = str(raw.messageid) || str(raw.messageId) || (out ? str(raw.id) : '');
  const chat = str(raw.chatid) || str(out?.jid) || str(out?.lid);
  if (!id || !chat) return undefined;
  const isGroup = typeof raw.isGroup === 'boolean' ? raw.isGroup : chat.endsWith('@g.us');
  const fromMe = !!raw.fromMe || !!raw.wasSentByApi || !!raw.byApi;

  // Quem mandou: v2 = "participant" (grupo) ou "out" (privado); /message/find = sender, sender_pn, sender_lid.
  const party = isGroup ? participant : out;
  const jids = [str(raw.sender_pn), str(raw.sender), str(raw.sender_lid), str(party?.jid), str(party?.lid),
    isGroup ? '' : chat].filter(Boolean);
  const senderPn = jids.find(jid => jid.endsWith('@s.whatsapp.net'));
  const senderLid = jids.find(jid => jid.endsWith('@lid'));

  const timestampRaw = num(raw.timestamp) || num(raw.messageTimestamp);
  const timestamp = timestampRaw ? (timestampRaw > 1e12 ? timestampRaw : timestampRaw * 1000) : Date.parse(str(raw.created)) || Date.now();

  const type = normalizeType(str(raw.messageType) || str(raw.type));
  const content = contentMedia(obj(raw.content));
  const mediaField = obj(raw.media);
  const mime = str(mediaField?.mime) || str(raw.media_mimetype);
  const size = num(mediaField?.size);
  const media = content.media
    ? { ...content.media, mime: content.media.mime || mime, size: content.media.size || size }
    : mediaFromType(type, mime, size, !!mediaField?.gif || !!mediaField?.gifPlayback);
  const text = (str(raw.text) || str(raw.body) || content.caption).trim();

  // Citação: v2 = objeto "quoted"; /message/find = campos quoted_* (e "quoted" com o ID).
  const q = obj(raw.quoted);
  const quotedContent = contentMedia(obj(content.context?.quotedMessage));
  const quotedId = str(q?.id) || str(raw.quoted_message_id) || str(raw.quoted) || str(content.context?.stanzaId) || str(content.context?.stanzaID);
  let quoted: GozapMessage['quoted'];
  if (quotedId) {
    const quotedType = normalizeType(str(q?.type) || str(raw.quoted_message_type));
    const quotedParty = obj(q?.participant) as Party | undefined;
    quoted = {
      id: quotedId,
      type: quotedType,
      text: (str(q?.text) || str(raw.quoted_text) || quotedContent.caption).trim(),
      participant: str(quotedParty?.jid) || str(quotedParty?.lid) || str(raw.quoted_participant) || str(content.context?.participant) || undefined,
      media: quotedContent.media ?? mediaFromType(quotedType, '', 0, false),
    };
  }

  return {
    id, chat, isGroup, fromMe, senderPn, senderLid,
    senderName: str(raw.senderName) || str(party?.name) || undefined,
    chatName: isGroup ? str(out?.name) || undefined : undefined,
    timestamp, type, text, media, quoted,
  };
}

/** Eventos do SSE que anunciam mensagem nova. Recibos (`messages_update`) e o resto não interessam. */
const ARRIVAL_EVENTS = new Set(['messages', 'message', 'messages.received', 'messages.upsert', 'messages.resolved']);
/** Marcas de "a própria instância mandou" (a resposta do bot também chega como `messages`). */
const OWN_FLAGS = ['IsFromMe', 'fromMe', 'wasSentByApi', 'byApi'];

/**
 * O SSE só diz que pode ter chegado mensagem: quem busca o conteúdo é o `/message/find`, então não é preciso
 * entender o formato do evento. Evento claramente da própria instância não conta. Na dúvida, conta (a busca é barata).
 */
export function isArrivalHint(eventName: string, payload: unknown): boolean {
  const body = obj(payload);
  const name = (str(body?.event) || eventName).toLowerCase();
  if (!ARRIVAL_EVENTS.has(name)) return false;
  const data = obj(body && 'data' in body ? body.data : payload);
  const info = obj(data?.Info);
  return ![data, info].some(record => OWN_FLAGS.some(flag => record?.[flag] === true));
}

function waContent(media: MediaInfo | undefined, text: string, contextInfo?: proto.IContextInfo): proto.IMessage {
  const common = { caption: text, mimetype: media?.mime, fileLength: media?.size, contextInfo };
  if (media?.kind === 'video') return { videoMessage: { ...common, gifPlayback: media.gif } };
  if (media?.kind === 'image') return { imageMessage: common };
  if (media?.kind === 'document') return { documentMessage: common };
  return contextInfo ? { extendedTextMessage: { text, contextInfo } } : { conversation: text };
}

/**
 * WAMessage "sintético" com o que o resto do bot usa: chave (conversa, ID, autor), texto ou legenda, mídia
 * (tipo, tamanho, GIF) e a mensagem citada. O download da mídia vai pela GoZap, não pelo WhatsApp.
 */
export function toWAMessage(m: GozapMessage): WAMessage {
  const key: WAMessage['key'] = { remoteJid: m.chat, id: m.id, fromMe: m.fromMe };
  if (m.isGroup) Object.assign(key, { participant: m.senderPn ?? m.senderLid, participantAlt: m.senderLid });
  else Object.assign(key, { remoteJidAlt: m.senderPn ?? m.senderLid });
  const contextInfo = m.quoted
    ? { stanzaId: m.quoted.id, participant: m.quoted.participant, quotedMessage: waContent(m.quoted.media, m.quoted.text) }
    : undefined;
  return {
    key,
    message: waContent(m.media, m.text, contextInfo),
    messageTimestamp: Math.floor(m.timestamp / 1000),
    pushName: m.senderName,
  };
}

// ---------------------------------------------------------------- mensagens já vistas

/**
 * IDs das mensagens já tratadas, gravados em disco ({id: quando}): o SSE e a busca de recuperação podem entregar
 * a mesma mensagem, e depois de reiniciar o bot não pode responder de novo o que já respondeu.
 */
export class SeenStore {
  private readonly ids: Map<string, number>;

  constructor(readonly file: string, private readonly keepMs: number) {
    const saved = readJson<unknown>(file, {});
    this.ids = new Map(Object.entries(obj(saved) ?? {}).filter((entry): entry is [string, number] => typeof entry[1] === 'number'));
  }

  has(id: string): boolean { return this.ids.has(id); }

  add(id: string): void {
    const now = Date.now();
    this.ids.set(id, now);
    // O Map guarda a ordem de inserção: apaga do mais antigo até sobrar o que ainda vale.
    for (const [old, at] of this.ids) {
      if (now - at <= this.keepMs && this.ids.size <= 5000) break;
      this.ids.delete(old);
    }
    writeJson(this.file, Object.fromEntries(this.ids));
  }
}

// ---------------------------------------------------------------- cliente

export type ListenHandlers = {
  /** O stream abriu (a cada conexão e reconexão). */
  onOpen: () => void;
  /** Pode ter chegado mensagem nova: hora de buscar no `/message/find`. Não traz o conteúdo. */
  onArrival: () => void;
  /** O stream caiu ou não abriu; tenta de novo em `delayMs`. */
  onDown: (error: unknown, delayMs: number) => void;
};

export class GozapClient {
  private readonly base: string;
  private readonly stopController = new AbortController();

  constructor(url: string, private readonly token: string) {
    this.base = url.replace(/\/+$/, '');
  }

  stop(): void { this.stopController.abort(); }

  private async call(path: string, body: unknown, timeoutMs: number): Promise<Response> {
    let response: Response;
    try {
      response = await fetch(`${this.base}${path}`, {
        method: 'POST',
        headers: { token: this.token, 'content-type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (error) {
      const notSent = systemCodes(error).some(code => NOT_SENT_CODES.has(code));
      throw new GozapError(`GoZap ${path}: ${notSent ? 'sem conexão com a API' : 'sem resposta da API (tempo esgotado ou conexão caiu)'}`,
        { cause: error, retryable: notSent, ambiguous: !notSent });
    }
    if (!response.ok) throw await responseError(path, response);
    return response;
  }

  private async json<T = AnyRecord>(path: string, body: unknown, timeoutMs = 30_000): Promise<T> {
    const response = await this.call(path, body, timeoutMs);
    const data = await response.json().catch(() => ({})) as AnyRecord;
    if (data.success === false) throw new GozapError(`GoZap ${path}: ${str(data.error) || 'recusou o pedido'}`, { code: str(data.code) || undefined });
    return data as T;
  }

  /**
   * Repete só o que com certeza não foi feito (`retryable`), algumas vezes com espera curta. Token recusado
   * não é repetido aqui: quem chamou decide quando tentar de novo.
   */
  private async retrying<T>(work: () => Promise<T>, delays = [2000, 5000, 10_000]): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      try { return await work(); }
      catch (error) {
        if (!(error instanceof GozapError) || !error.retryable || error.status === 401 || attempt >= delays.length) throw error;
        await wait(delays[attempt]!, this.stopController.signal);
      }
    }
  }

  sendText(to: string, text: string, replyTo?: string): Promise<unknown> {
    return this.retrying(() => this.json('/send/text', { number: to, text, ...(replyTo ? { reply_to_message_id: replyTo } : {}) }));
  }

  react(chat: string, messageId: string, reaction: string, sender?: string): Promise<unknown> {
    return this.retrying(() => this.json('/message/react', { chatid: chat, messageid: messageId, reaction, ...(sender ? { sender } : {}) }), [2000]);
  }

  /**
   * Envia a figurinha. Só repete quando a GoZap com certeza não recebeu o pedido: tempo esgotado ou resposta
   * ambígua viram GozapError com `ambiguous`, e quem chamou NÃO deve mandar de novo (sairia duplicada).
   */
  sendSticker(to: string, file: Buffer, mimetype: string, options: { withAudio: boolean; packName?: string; publisher?: string }): Promise<unknown> {
    return this.retrying(() => this.json('/send/sticker', {
      number: to, base64: `data:${mimetype};base64,${file.toString('base64')}`, mimetype, with_audio: options.withAudio,
      ...(options.packName ? { pack_name: options.packName } : {}), ...(options.publisher ? { pack_publisher: options.publisher } : {}),
    }, 120_000));
  }

  /** Mídia de uma mensagem do histórico da instância (o binário, com `?download=1`), até `maxBytes`. */
  download(messageId: string, maxBytes: number): Promise<Buffer> {
    // Inclui o 409 (a GoZap pediu ao remetente para subir o arquivo de novo): espera um pouco e tenta outra vez.
    return this.retrying(async () => {
      const response = await this.call('/message/download?download=1', { messageid: messageId }, 90_000);
      if (!/json/i.test(response.headers.get('content-type') ?? '')) return readLimited(response, maxBytes);
      // Sem o binário: a resposta traz o link temporário (público) da mídia.
      const data = await response.json() as AnyRecord;
      const url = str(data.media_url) || str(data.fileURL);
      if (!url) throw new GozapError(`GoZap /message/download: ${str(data.error) || 'resposta sem a mídia'}`, { code: str(data.code) || undefined });
      const file = await fetch(url, { signal: AbortSignal.timeout(90_000) }).catch((error: unknown) => {
        throw new GozapError('GoZap /media: sem resposta ao baixar a mídia', { cause: error, retryable: true });
      });
      if (!file.ok) throw new GozapError(`GoZap /media respondeu ${file.status}`, { status: file.status, retryable: file.status >= 500 });
      return readLimited(file, maxBytes);
    }, [5000, 10_000]);
  }

  /**
   * Mensagens desde `since` (ms), da mais antiga para a mais nova. O /message/find devolve da mais nova para a
   * mais antiga, então pagina até passar de `since`.
   */
  async recent(since: number): Promise<GozapMessage[]> {
    const found: GozapMessage[] = [];
    let cursor = 'start';
    for (let page = 0; page < FIND_MAX_PAGES && cursor; page++) {
      const data = await this.retrying(() => this.json<{ messages?: unknown[]; next_cursor?: string }>('/message/find', { limit: FIND_PAGE, cursor }));
      const messages = (data.messages ?? []).map(item => obj(item)).filter((item): item is AnyRecord => !!item)
        .map(normalizeMessage).filter((m): m is GozapMessage => !!m);
      found.push(...messages.filter(m => m.timestamp >= since));
      if (!messages.length || messages.some(m => m.timestamp < since)) break;
      cursor = str(data.next_cursor);
    }
    return found.sort((a, b) => a.timestamp - b.timestamp);
  }

  /**
   * Fica ouvindo o `GET /sse` até `stop()`. Reconecta sozinho com espera crescente (até 60 s; 5 min se o token for
   * recusado) e reabre o stream se ele ficar mudo (sem nem o `: ping`) por alguns minutos.
   */
  async listen(handlers: ListenHandlers): Promise<void> {
    const stopSignal = this.stopController.signal;
    let attempt = 0;
    while (!stopSignal.aborted) {
      const controller = new AbortController();
      const stop = () => controller.abort();
      stopSignal.addEventListener('abort', stop, { once: true });
      let lastByte = Date.now();
      const watchdog = setInterval(() => {
        if (Date.now() - lastByte > STALE_MS) controller.abort(new GozapError(`o stream ficou ${STALE_MS / 60_000} min sem dados`));
      }, 15_000);
      const openedAt = Date.now();
      let failure: unknown;
      try {
        const response = await fetch(`${this.base}/sse`, {
          headers: { token: this.token, accept: 'text/event-stream', 'cache-control': 'no-cache' },
          signal: controller.signal,
        }).catch((error: unknown) => {
          throw new GozapError('GoZap /sse: sem conexão com a API', { cause: error, retryable: true });
        });
        if (!response.ok || !response.body) throw await responseError('/sse', response);
        lastByte = Date.now();
        handlers.onOpen();
        await this.readEvents(response.body, () => { lastByte = Date.now(); }, handlers.onArrival);
        failure = new GozapError('a GoZap fechou o stream');
      } catch (error) {
        // Abortado pelo vigia: o motivo é o stream mudo, não o "AbortError" genérico.
        failure = controller.signal.reason instanceof GozapError ? controller.signal.reason : error;
      } finally {
        clearInterval(watchdog);
        stopSignal.removeEventListener('abort', stop);
      }
      if (stopSignal.aborted) break;
      // Conexão que durou um bom tempo era saudável: a espera volta para o começo.
      if (Date.now() - openedAt > 60_000) attempt = 0;
      const delay = failure instanceof GozapError && failure.status === 401
        ? AUTH_RETRY_MS : Math.min(MAX_BACKOFF_MS, 1000 * 2 ** Math.min(attempt++, 6));
      handlers.onDown(failure, delay);
      await wait(delay, stopSignal);
    }
  }

  /** Lê os quadros do SSE ("event:", "data:", linha em branco); comentários (": ping") só contam como sinal de vida. */
  private async readEvents(body: ReadableStream<Uint8Array>, alive: () => void, onArrival: () => void): Promise<void> {
    const decoder = new TextDecoder();
    let buffer = '', event = '', data: string[] = [];
    const dispatch = () => {
      if (data.length) {
        let payload: unknown;
        try { payload = JSON.parse(data.join('\n')); } catch { payload = undefined; }
        if (isArrivalHint(event || 'message', payload)) onArrival();
      }
      event = ''; data = [];
    };
    for await (const chunk of body as unknown as AsyncIterable<Uint8Array>) {
      alive();
      buffer += decoder.decode(chunk, { stream: true });
      let newline: number;
      while ((newline = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, newline).replace(/\r$/, '');
        buffer = buffer.slice(newline + 1);
        if (!line) dispatch();
        else if (line.startsWith('event:')) event = line.slice(6).trim();
        else if (line.startsWith('data:')) data.push(line.slice(5).replace(/^ /, ''));
      }
    }
  }
}

async function readLimited(response: Response, maxBytes: number): Promise<Buffer> {
  if (Number(response.headers.get('content-length')) > maxBytes) throw new GozapError('mídia grande demais', { code: 'too_large' });
  if (!response.body) return Buffer.alloc(0);
  const chunks: Uint8Array[] = [];
  let total = 0;
  for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
    total += chunk.length;
    if (total > maxBytes) throw new GozapError('mídia grande demais', { code: 'too_large' });
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}
