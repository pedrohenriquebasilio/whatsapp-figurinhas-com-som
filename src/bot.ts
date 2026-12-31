import { spawn } from 'node:child_process';
import { mkdir } from 'node:fs/promises';
import { availableParallelism } from 'node:os';
import { join } from 'node:path';
import { createInterface, type Interface } from 'node:readline';
import makeWASocket, {
  DEFAULT_CONNECTION_CONFIG, DisconnectReason, downloadMediaMessage, fetchLatestWaWebVersion, jidDecode, jidNormalizedUser,
  normalizeMessageContent, useMultiFileAuthState, type WAMessage, type WASocket, type WAVersion,
} from '@whiskeysockets/baileys';
import pino from 'pino';
import qrcode from 'qrcode-terminal';
import { AllowFile, ContactStore, readJson, writeJson } from './allowlist.js';
import {
  ADMIN_HELP_TEXT, allowedNumberWarnings, commandArgument, findMedia, findMessageLink, formatTime, HELP_TEXT, messageText,
  parseClip, parseCommand, parseFit, parseUpdateAction, phoneVariants, shortHelpText, type UpdateAction,
} from './commands.js';
import {
  createAnimatedSticker, createStaticSticker, createStickerVideo, DEFAULT_SECONDS, MAX_INPUT_BYTES, MAX_SECONDS, MAX_SOUND_SECONDS,
  type StickerResult, type StickerVideo,
} from './convert.js';
import { GOZAP_STICKER_SECONDS, GozapClient, GozapError, SeenStore, toWAMessage, type GozapMessage } from './gozap.js';
import {
  classifyError, DownloadError, errorFooter, ErrorLog, formatErrorDetail, formatErrorList, SendError, technicalText,
  type ErrorContext,
} from './errors.js';
import { checkTools, ConversionError, ffmpegVersion } from './ffmpeg.js';
import { downloadFromLink, LinkError, PLATFORM_NAME, youtubeStart, type FoundLink, type LinkClip } from './link-download.js';
import { Pacer, RateLimiter } from './limits.js';
import { PendingStore, slimMessage, type PendingJob } from './pending.js';
import { FairQueue, TimeoutError, withTimeout, type AddResult, type RefusalReason } from './queue.js';
import { markConnected, setQr, startQrPage } from './qr-page.js';
import { sendSoundSticker, uploadStickerAudio } from './sound-sticker.js';
import { attachPrompt, detachPrompt, header, lines, log, paint, status } from './terminal.js';
import {
  checkForUpdate, EXIT_CRASH, EXIT_RESTART, EXIT_RESTART_INSTALL, installedVersion, ROOT, saveEnvSetting, UPDATE_INTERVAL_MS,
  type UpdateCheck,
} from './updater.js';

// ---------------------------------------------------------------- configuração (.env)
const AUTH_DIR = process.env.AUTH_DIR || './sessao';
/** Pedidos pendentes e registro de erros. */
const DATA_DIR = process.env.DATA_DIR || './dados';
const QR_PORT = Number(process.env.QR_PORT || 3999);
const numberList = (value: string | undefined) => (value ?? '').split(/[,;\s]+/).filter(n => /\d/.test(n));
/** Quem pode usar o bot (números, grupos, "contatos"), relido quando o arquivo muda. Ausente ou vazio = só o dono. */
const ALLOW_FILE = new AllowFile(process.env.LIBERADOS_FILE || join(DATA_DIR, 'liberados.txt'));
/** Contatos salvos na agenda do dono, para a entrada "contatos" do arquivo de liberados. */
const contacts = new ContactStore(join(DATA_DIR, 'contatos.json'));
/** Grupos do número ({jid: nome}), para achar o JID a pôr no arquivo de liberados. */
const GROUPS_FILE = join(DATA_DIR, 'grupos.json');
/** Última versão do WhatsApp Web que o servidor aceitou: usada quando a busca da versão atual falha. */
const WA_VERSION_FILE = join(DATA_DIR, 'versao-wa.json');
/** Números extras liberados, somados ao arquivo de liberados. */
const ALLOWED_LIST = numberList(process.env.ALLOWED_NUMBERS);
const ALLOWED = new Set(ALLOWED_LIST.flatMap(phoneVariants));
/** Quem pode usar os comandos de dono (!atualizar, !erros), além do próprio número do bot. */
const ADMIN_LIST = numberList(process.env.ADMIN_NUMBERS);
const ADMIN = new Set(ADMIN_LIST.flatMap(phoneVariants));
/** Atualização automática: ligada, a não ser que AUTO_UPDATE=false (ou "!atualizar off"). */
let autoUpdate = process.env.AUTO_UPDATE !== 'false';
/** Nome mostrado ao tocar na figurinha (metadados EXIF). */
const STICKER_META = { packName: process.env.STICKER_PACK_NAME ?? 'Criada por Dexter', publisher: process.env.STICKER_PUBLISHER ?? '' };
/** DEBUG=true registra a chegada de cada mensagem e o tempo das etapas (sem conteúdo; de números, só os 4 últimos dígitos de quem foi recusado). */
const DEBUG = process.env.DEBUG === 'true';
const CORES = availableParallelism();
/** Rodando no Termux (Android): celular esquenta e tem menos memória, então uma figurinha por vez por padrão. */
const TERMUX = process.platform === 'android' || !!process.env.TERMUX_VERSION;
/** Figurinhas feitas ao mesmo tempo. Padrão pelo computador: 1 (até 3 núcleos ou celular), 2 (4 a 7), 3 (8 ou mais). */
const MAX_PARALLEL = Math.max(1, Number(process.env.MAX_PARALLEL) || (TERMUX ? 1 : CORES >= 8 ? 3 : CORES >= 4 ? 2 : 1));
/**
 * Número do bot (DDI + DDD + número) para conectar por CÓDIGO em vez de QR: é o jeito de conectar quando o bot
 * roda no mesmo celular do WhatsApp (Termux), onde não dá para escanear a própria tela.
 */
const PAIRING_NUMBER = phoneVariants(process.env.PAIRING_NUMBER ?? '')[0] ?? '';
/** Pedidos na fila no total (fazendo + esperando). */
const MAX_PENDING = Math.max(1, Number(process.env.MAX_PENDING) || 20);
/** Ao voltar de uma queda, responde pedidos mandados até tantos minutos atrás. */
const MAX_AGE_MINUTES = Math.max(1, Number(process.env.MAX_MESSAGE_AGE_MINUTES) || 180);
/** Ritmo máximo de mensagens enviadas pelo bot (respostas, reações, figurinhas). */
const MAX_MESSAGES_PER_MINUTE = Math.max(10, Number(process.env.MAX_MESSAGES_PER_MINUTE) || 60);
// Anti-flood (quem cuida do bot não entra nesses limites).
const PER_PERSON_PENDING = 2;       // pedidos de uma pessoa na fila ao mesmo tempo
const PER_CHAT_PENDING = 6;         // pedidos de uma conversa (grupo) na fila ao mesmo tempo
const PERSON_PER_MINUTE = 6;        // comandos por pessoa por minuto
const GROUP_PER_MINUTE = 20;        // comandos por grupo por minuto
const JOB_TIMEOUT_MS = 3 * 60_000;  // tempo máximo de um pedido
/** Respondido com mais atraso que isso (o bot estava fora do ar) ganha um "desculpe a demora". */
const LATE_MS = 2 * 60_000;
const LATE_TEXT = 'Desculpe a demora: eu estava fora do ar quando você mandou.';

/**
 * TRANSPORTE=gozap: o SSE avisa que chegou mensagem, a busca no /message/find traz o conteúdo, e as respostas saem
 * pela API HTTP da GoZap. Nenhum socket do Baileys é aberto.
 * O token (GOZAP_TOKEN) vai só no header e nunca é mostrado.
 */
const GOZAP = (process.env.TRANSPORTE || 'baileys').trim().toLowerCase() === 'gozap';
const GOZAP_URL = (process.env.GOZAP_URL ?? '').trim();
const GOZAP_TOKEN = (process.env.GOZAP_TOKEN ?? '').trim();
const gozap = GOZAP && GOZAP_URL && GOZAP_TOKEN ? new GozapClient(GOZAP_URL, GOZAP_TOKEN) : undefined;
/** Mensagens já tratadas no modo GoZap, em disco: nada é respondido duas vezes, nem depois de reiniciar. */
const seen = GOZAP ? new SeenStore(join(DATA_DIR, 'gozap-vistas.json'), Math.max(24 * 60, MAX_AGE_MINUTES * 2) * 60_000) : undefined;
/** Ajuda conforme o transporte: pela GoZap toda figurinha animada vai até 5 s. */
const HELP = GOZAP ? shortHelpText(GOZAP_STICKER_SECONDS) : HELP_TEXT;

const logger = pino({ level: process.env.LOG_LEVEL || 'silent' });
let socket: WASocket;
let reconnectAttempt = 0;
let reconnectTimer: NodeJS.Timeout | undefined;
let updateTimer: NodeJS.Timeout | undefined;
let stopping = false;
/** Baixando uma versão nova: pedidos novos esperam o bot reabrir. */
let updating = false;

/**
 * Falha na janela: uma linha curta (com o motivo apagado ao lado). A pilha só aparece com DEBUG=true;
 * os detalhes completos ficam em dados/erros.jsonl e no "erros <ref>".
 */
function logError(text: string, error?: unknown, reason?: string): void {
  log.fail(text, reason);
  if (DEBUG && error instanceof Error && error.stack) log.detail(error.stack.split('\n').slice(1, 7).map(l => l.trim()).join('\n'));
}
const seconds = (ms: number) => `${(ms / 1000).toFixed(1).replace('.', ',')} s`;
/** Nome do comando como a pessoa digita ("figurinha" → "!fig"). */
const commandName = (command: string) => command === 'figurinha' ? '!fig' : `!${command}`;
/** Contagem desde que o bot abriu, para o "status". */
const stats = { stickers: 0, failures: 0, since: Date.now() };

const errorLog = new ErrorLog(DATA_DIR);
const pending = new PendingStore(DATA_DIR);
const pacer = new Pacer(MAX_MESSAGES_PER_MINUTE, 20);
const personLimiter = new RateLimiter(PERSON_PER_MINUTE, 60_000);
const groupLimiter = new RateLimiter(GROUP_PER_MINUTE, 60_000);
/** Avisos de limite: no máximo um a cada 2 minutos por pessoa/conversa, para o próprio aviso não virar flood. */
const noticeLimiter = new RateLimiter(1, 2 * 60_000);

const queue = new FairQueue({
  parallel: MAX_PARALLEL, perPerson: PER_PERSON_PENDING, perChat: PER_CHAT_PENDING, maxTotal: MAX_PENDING,
  timeoutMs: JOB_TIMEOUT_MS + 60_000,
  onError: (error, job) => {
    const entry = errorLog.record(error, 'fila', { pedido: job.id.slice(-8) });
    logError(`pedido interrompido  ${entry.code} · ref ${entry.ref}`, error, technicalText(error));
  },
});

// ---------------------------------------------------------------- utilidades

const handled = new Set<string>();
// Na GoZap só o ID: o /message/find pode trazer a mesma conversa como telefone ou como @lid.
const messageId = (message: WAMessage) => GOZAP ? message.key.id! : `${message.key.remoteJid}|${message.key.id}`;
function firstTime(message: WAMessage): boolean {
  const id = messageId(message);
  if (handled.has(id) || seen?.has(id)) return false;
  handled.add(id);
  seen?.add(id);
  if (handled.size > 5000) handled.delete(handled.values().next().value!);
  return true;
}

const isGroup = (jid: string | null | undefined) => !!jid?.endsWith('@g.us');
/** Quem mandou, para os limites por pessoa (a mesma pessoa em grupos diferentes conta junto). */
const personOf = (message: WAMessage) => message.key.fromMe ? 'eu' : (message.key.participant || message.key.remoteJid || '?');

const senderJids = (message: WAMessage) => {
  const key = message.key;
  return isGroup(key.remoteJid) ? [key.participantAlt, key.participant] : [key.remoteJidAlt, key.remoteJid];
};
/** O @lid de quem mandou (sem aparelho), se a mensagem tiver. */
const senderLid = (message: WAMessage) => {
  const lid = senderJids(message).find(jid => jid?.endsWith('@lid'));
  return lid ? jidNormalizedUser(lid) : undefined;
};

/** Telefone de quem mandou a mensagem, resolvendo o formato @lid quando preciso. */
async function senderPhone(message: WAMessage): Promise<string | undefined> {
  const candidates = senderJids(message);
  for (const jid of candidates) if (jid?.endsWith('@s.whatsapp.net')) return jidDecode(jid)?.user;
  const lid = candidates.find(jid => jid?.endsWith('@lid'));
  if (lid && !GOZAP) {
    const pn = await socket.signalRepository.lidMapping.getPNForLID(lid).catch(() => null);
    if (pn) return jidDecode(pn)?.user;
  }
  return undefined;
}

/** Quem cuida do bot: o próprio número do bot (mensagem "de mim") ou um número do ADMIN_NUMBERS. */
async function isAdmin(message: WAMessage): Promise<boolean> {
  if (message.key.fromMe) return true;
  if (!ADMIN.size) return false;
  const phone = await senderPhone(message);
  return !!phone && ADMIN.has(phone);
}

/** Tira emoji e símbolos que o cmd do Windows não mostra (viram quadradinhos). */
const plainName = (name: string | null | undefined) =>
  (name ?? '').replace(/[\u{1F000}-\u{1FAFF}\u{2600}-\u{27BF}\u{FE0F}\u{200D}\u{E0020}-\u{E007F}]/gu, '').replace(/\s+/g, ' ').trim();

/** "5511987654321" → "+55 11 98765-4321". Outros países: "+<dígitos>". */
function formatPhone(digits: string): string {
  if (digits.startsWith('55') && (digits.length === 12 || digits.length === 13)) {
    const local = digits.slice(4);
    return `+55 ${digits.slice(2, 4)} ${local.slice(0, -4)}-${local.slice(-4)}`;
  }
  return `+${digits}`;
}

const groupNames = new Map<string, string>();
/** Nome original de cada grupo do número, gravado em dados/grupos.json. */
const groupSubjects = new Map(Object.entries(readJson<Record<string, string>>(GROUPS_FILE, {})));
function rememberGroups(list: { id?: string | null; subject?: string | null }[]): void {
  let changed = false;
  for (const { id, subject } of list) {
    if (!id || !subject || groupSubjects.get(id) === subject) continue;
    groupSubjects.set(id, subject);
    groupNames.set(id, plainName(subject) || 'grupo');
    changed = true;
  }
  if (changed) writeJson(GROUPS_FILE, Object.fromEntries(groupSubjects));
}

type ContactInfo = { id?: string | null; lid?: string | null; phoneNumber?: string | null; name?: string | null };
/** Guarda os contatos salvos na agenda (os que têm "name"), pelo número e pelo @lid. */
async function rememberContacts(list: ContactInfo[]): Promise<void> {
  for (const contact of list) {
    if (!contact.name) continue;
    const jids = [contact.id, contact.phoneNumber, contact.lid].filter((jid): jid is string => !!jid);
    let phone = jids.find(jid => jid.endsWith('@s.whatsapp.net'));
    const lid = jids.find(jid => jid.endsWith('@lid'));
    if (!phone && lid) phone = await socket.signalRepository.lidMapping.getPNForLID(lid).catch(() => null) ?? undefined;
    const digits = phone ? jidDecode(phone)?.user : undefined;
    if (digits) contacts.add(digits);
    if (lid) contacts.add(jidNormalizedUser(lid));
  }
}
async function groupName(jid: string): Promise<string> {
  const cached = groupNames.get(jid);
  if (cached) return cached;
  if (GOZAP) return plainName(groupSubjects.get(jid)) || 'grupo';
  const name = plainName(await socket.groupMetadata(jid).then(meta => meta.subject).catch(() => '')) || 'grupo';
  groupNames.set(jid, name);
  return name;
}

/**
 * Quem mandou, para a janela: "+55 11 98765-4321 (Maria)" ou, em grupo, "Amigos · +55 11 91234-5678 (Ana)".
 * Só aparece na janela do bot; o registro de erros (dados/erros.jsonl) não guarda números.
 */
async function who(message: WAMessage): Promise<string> {
  const jid = message.key.remoteJid;
  const name = plainName(message.pushName);
  let person: string;
  if (message.key.fromMe) person = 'número do bot';
  else {
    const phone = await senderPhone(message).catch(() => undefined);
    person = phone ? `${formatPhone(phone)}${name ? ` (${name})` : ''}` : name || 'contato';
  }
  return isGroup(jid) ? `${paint.cyan(await groupName(jid!))} · ${person}` : person;
}

/** Liberado pelo arquivo de liberados (+ ALLOWED_NUMBERS e ADMIN_NUMBERS). Recusado = ignorado em silêncio. */
async function allowed(message: WAMessage): Promise<boolean> {
  if (message.key.fromMe) return true;
  const entries = ALLOW_FILE.get();
  if (entries.everyone) return true; // "todos": antes de descobrir número ou @lid, que podem não aparecer
  const jid = message.key.remoteJid;
  if (isGroup(jid) && entries.groups.has(jid!.toLowerCase())) return true;
  const phone = await senderPhone(message);
  const variants = phone ? phoneVariants(phone) : [];
  if (variants.some(v => entries.phones.has(v) || ALLOWED.has(v) || ADMIN.has(v))) return true;
  if (entries.contacts) {
    const lid = senderLid(message);
    if (variants.some(v => contacts.has(v)) || (lid && contacts.has(lid))) return true;
  }
  if (DEBUG) log.debug(`recusado: remetente ${phone ? `…${phone.slice(-4)} (${phone.length} dígitos) não está em ${ALLOW_FILE.file}` : 'sem número conhecido (só @lid, sem mapa para telefone)'}`);
  return false;
}

/** Todo envio passa pelo Pacer: em rajadas, as mensagens saem no ritmo seguro, na ordem. */
async function send(...args: Parameters<WASocket['sendMessage']>) {
  await pacer.wait();
  return socket.sendMessage(...args);
}

/**
 * Para onde a GoZap manda a resposta: no privado, o telefone de quem mandou (a conversa pode vir como @lid);
 * em grupo, o próprio grupo.
 */
const gozapTarget = (message: WAMessage) =>
  isGroup(message.key.remoteJid) ? message.key.remoteJid! : (message.key.remoteJidAlt?.endsWith('@s.whatsapp.net') ? message.key.remoteJidAlt : message.key.remoteJid!);

/** Texto citando a mensagem, sem passar pelo Pacer (quem chama já esperou a vez). */
function sendText(message: WAMessage, text: string): Promise<unknown> {
  if (gozap) return gozap.sendText(gozapTarget(message), text, message.key.id ?? undefined);
  return socket.sendMessage(message.key.remoteJid!, { text }, { quoted: message });
}

async function reply(message: WAMessage, text: string): Promise<void> {
  await pacer.wait();
  await sendText(message, text).catch(error => log.warn('não consegui responder', technicalText(error)));
}

async function react(message: WAMessage, emoji: string): Promise<void> {
  if (!gozap) { await send(message.key.remoteJid!, { react: { text: emoji, key: message.key } }).catch(() => {}); return; }
  await pacer.wait();
  await gozap.react(message.key.remoteJid!, message.key.id!, emoji, message.key.participant ?? undefined)
    .catch(error => log.warn('não consegui pôr a reação na mensagem', technicalText(error)));
}

/** Aviso dispensável (limites): só sai se não foi dado há pouco para `key` e se o ritmo de envio permitir agora. */
async function notice(message: WAMessage, key: string, text: string): Promise<boolean> {
  if (!noticeLimiter.hit(key) || !pacer.tryTake()) return false;
  await sendText(message, text).catch(() => {});
  return true;
}

const wait = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

/** Tenta de novo uma vez (rede instável, upload que caiu). Erros de conversão e de link não são repetidos. */
async function retryOnce<T>(work: () => Promise<T>, label: string): Promise<T> {
  try { return await work(); }
  catch (error) {
    if (error instanceof ConversionError || error instanceof LinkError) throw error;
    if (DEBUG) log.debug(`${label} falhou, tentando de novo: ${technicalText(error)}`);
    await wait(1500);
    return work();
  }
}

async function download(source: WAMessage): Promise<Buffer> {
  if (gozap) {
    try { return await gozap.download(source.key.id!, MAX_INPUT_BYTES); }
    catch (error) {
      if (error instanceof GozapError && (error.code === 'too_large' || error.status === 413)) throw new ConversionError('O arquivo passa de 16 MB.', 'TAMANHO');
      // Instância fora do ar fica como está (o pedido é adiado); o resto é falha de download.
      if (error instanceof GozapError && error.retryable) throw error;
      throw new DownloadError(technicalText(error), { cause: error });
    }
  }
  try {
    const buffer = await retryOnce(() => downloadMediaMessage(source, 'buffer',
      { options: { signal: AbortSignal.timeout(60_000) } }, { logger, reuploadRequest: socket.updateMediaMessage }), 'Download');
    if (buffer.length > MAX_INPUT_BYTES) throw new ConversionError('O arquivo passa de 16 MB.', 'TAMANHO');
    return buffer;
  } catch (error) {
    if (error instanceof ConversionError) throw error;
    throw new DownloadError(error instanceof Error ? error.message : String(error), { cause: error });
  }
}

type ReportOptions = {
  context?: ErrorContext;
  /** Código no lugar do reconhecido automaticamente (ex.: SOM-RECUSADO). */
  code?: string;
  /** Quem usou (para a linha da janela: "+55 ... usou !som"). */
  actor?: string;
  /** Só registra, sem linha na janela (quando o resultado já aparece em outra linha). */
  silent?: boolean;
};

/** Registra o erro (janela + dados/erros.jsonl) e devolve o texto curto para o usuário. */
function reportError(error: unknown, where: string, options: ReportOptions = {}) {
  const classified = classifyError(error);
  const code = options.code ?? classified.code;
  const entry = errorLog.record(error, where, options.context, { code });
  if (!options.silent) {
    // Erro "do usuário" (arquivo grande, link privado...) sem pilha; o resto com a pilha (só com DEBUG).
    const userError = error instanceof ConversionError || error instanceof LinkError;
    logError(options.actor ? `${options.actor} usou ${where}` : where, userError ? undefined : error,
      `${code} · ref ${entry.ref} · ${userError ? error.message : technicalText(error)}`);
  }
  return { code, ref: entry.ref, user: classified.user, footer: errorFooter(code, entry.ref) };
}

// ---------------------------------------------------------------- pedidos

/** GoZap: falha em que o envio pode ter saído (não repetir) ou em que nada saiu e a instância está fora (adiar o pedido). */
const gozapUnsure = (error: unknown) => error instanceof GozapError && (error.ambiguous || error.retryable);

async function sendPlainSticker(message: WAMessage, result: StickerResult): Promise<void> {
  if (gozap) {
    // Sem retryOnce: o cliente só repete o que com certeza não saiu, para a figurinha não chegar duas vezes.
    await pacer.wait();
    try {
      await gozap.sendSticker(gozapTarget(message), result.sticker, 'image/webp',
        { withAudio: false, packName: STICKER_META.packName, publisher: STICKER_META.publisher });
    } catch (error) {
      if (gozapUnsure(error)) throw error;
      throw new SendError(technicalText(error), { cause: error });
    }
    return;
  }
  try {
    await retryOnce(() => send(message.key.remoteJid!,
      { sticker: result.sticker, isAnimated: result.animated, width: 512, height: 512 }, { quoted: message }), 'Envio da figurinha');
  } catch (error) {
    throw new SendError(technicalText(error), { cause: error });
  }
}

type UploadedAudio = ReturnType<typeof uploadStickerAudio>;

/** Tenta a figurinha com som; devolve um aviso se precisou cair para a versão sem som. */
async function trySoundSticker(message: WAMessage, media: { gif: boolean }, result: StickerResult,
  uploadedAudio: UploadedAudio | undefined, context: ErrorContext): Promise<{ sent: boolean; notice?: string; issue?: string }> {
  if (!result.hasAudio) return { sent: false, notice: media.gif ? 'GIF não tem som, então mandei sem som.' : 'Esse vídeo não tem áudio, então mandei sem som.' };
  if (result.audioSilent) return { sent: false, notice: 'O áudio desse vídeo está mudo, então mandei sem som.' };
  if (!result.audio) {
    const { footer, code, ref } = reportError(result.audioError ?? new Error('áudio vazio'), '!som (extrair áudio)', { context, code: 'AUDIO', silent: true });
    return { sent: false, notice: `Não consegui extrair o áudio desse vídeo, então mandei sem som. ${footer}`, issue: `${code} · ref ${ref}` };
  }
  let attempt = 0;
  try {
    await retryOnce(async () => {
      await pacer.wait();
      // Na 1ª tentativa usa o áudio que já subiu durante a conversão; na 2ª sobe de novo.
      return sendSoundSticker(socket, message.key.remoteJid!, {
        sticker: result.sticker, audio: result.audio!, durationMs: result.durationMs, quoted: message,
        uploadedAudio: attempt++ === 0 ? uploadedAudio : undefined,
      });
    }, 'Envio com som');
    return { sent: true };
  } catch (error) {
    const { footer, code, ref } = reportError(new SendError(technicalText(error), { cause: error }), '!som (envio com som)',
      { context, code: 'SOM-RECUSADO', silent: true });
    return { sent: false, notice: `O WhatsApp recusou a versão com som, então mandei sem som. ${footer}`, issue: `${code} · ref ${ref}` };
  }
}

/**
 * GoZap: manda o MP4 com `with_audio` (a GoZap monta a figurinha com som). Se ela recusar, devolve o aviso e a
 * figurinha sai sem som. Resposta ambígua ou instância fora do ar sobem como erro: mandar sem som logo em seguida
 * poderia duplicar a figurinha.
 */
async function tryGozapSoundSticker(message: WAMessage, media: { gif: boolean }, video: StickerVideo,
  context: ErrorContext): Promise<{ sent: boolean; notice?: string; issue?: string }> {
  if (!video.hasAudio) return { sent: false, notice: media.gif ? 'GIF não tem som, então mandei sem som.' : 'Esse vídeo não tem áudio, então mandei sem som.' };
  if (video.audioSilent) return { sent: false, notice: 'O áudio desse vídeo está mudo, então mandei sem som.' };
  await pacer.wait();
  try {
    await gozap!.sendSticker(gozapTarget(message), video.video, 'video/mp4',
      { withAudio: true, packName: STICKER_META.packName, publisher: STICKER_META.publisher });
    return { sent: true };
  } catch (error) {
    if (gozapUnsure(error)) throw error;
    const { footer, code, ref } = reportError(new SendError(technicalText(error), { cause: error }), '!som (envio com som)',
      { context, code: 'SOM-RECUSADO', silent: true });
    return { sent: false, notice: `O WhatsApp recusou a versão com som, então mandei sem som. ${footer}`, issue: `${code} · ref ${ref}` };
  }
}

async function linkDownload(link: FoundLink, maxBytes: number, clip: LinkClip) {
  return downloadFromLink(link, { maxBytes, clip, log: DEBUG ? m => log.debug(`link: ${m}`) : undefined });
}

/** Aviso sobre o trecho usado ("Usei de 0:42 a 0:52."), quando não foi o vídeo inteiro desde o começo. */
function clipNotice(result: Pick<StickerResult, 'startSeconds' | 'clipSeconds' | 'durationMs' | 'trimmed'>, startOffset: number,
  explicit: boolean, cut = false): string | undefined {
  const start = startOffset + (result.startSeconds ?? 0);
  const end = start + (result.clipSeconds ?? result.durationMs / 1000);
  const limit = cut ? ` (a figurinha vai até ${GOZAP_STICKER_SECONDS} s)` : '';
  if (explicit || start > 0) return `Usei o trecho de ${formatTime(start)} a ${formatTime(end)}${limit}.`;
  if (result.trimmed && GOZAP) return `Usei só os primeiros ${GOZAP_STICKER_SECONDS} segundos (o máximo). Para outro trecho, mande por exemplo *!som 0:42*.`;
  if (result.trimmed) return `Usei só os primeiros ${DEFAULT_SECONDS} segundos. Para outro trecho, mande por exemplo *!som 0:42*; ` +
    `para mais tempo (até ${MAX_SOUND_SECONDS} s com som), *!som 0:42-1:05*.`;
  return undefined;
}

/** O pedido tem o que precisa? Devolve o texto de orientação se não tiver (sem mídia, grande demais, tempo errado). */
function requestProblem(command: 'som' | 'figurinha', text: string, message: WAMessage): string | undefined {
  const media = findMedia(message);
  if (!media && !findMessageLink(message)) {
    return command === 'som'
      ? 'Mande um vídeo com a legenda *!som*, responda a um vídeo com *!som*, ou mande *!som <link>* do TikTok, Instagram ou YouTube.'
      : 'Mande uma foto, vídeo ou GIF com a legenda *!fig*, responda a um deles com *!fig*, ou mande *!fig <link>*.';
  }
  if (media && media.fileLength > MAX_INPUT_BYTES) return 'Esse arquivo passa de 16 MB. Corte o vídeo ou mande um menor.';
  const clip = parseClip(text);
  if (clip && 'error' in clip) return clip.error;
  return undefined;
}

/** Faz uma figurinha (!som ou !fig). Erros viram uma resposta curta com código e referência. */
async function handle(job: PendingJob): Promise<void> {
  const { command, text, message } = job;
  if (command !== 'som' && command !== 'figurinha') return;
  const problem = requestProblem(command, text, message);
  if (problem) { await reply(message, problem); return; }
  const media = findMedia(message);
  const link = media ? undefined : findMessageLink(message);
  const actor = await who(message);
  const name = commandName(command);

  // Trecho: "!som 0:42" / "!som 0:42-0:47"; sem isso, o tempo do link do YouTube (?t=42), se houver.
  const parsedClip = parseClip(text) as Exclude<ReturnType<typeof parseClip>, { error: string }>;
  const linkStart = link?.platform === 'youtube' ? youtubeStart(link.url) : undefined;
  const clip = parsedClip ?? (linkStart ? { start: linkStart } : undefined);
  // Sem pedir o fim do trecho, saem 10 s. Pedindo, vai até 30 s com som (figurinha comum continua em 10 s).
  // Pela GoZap toda figurinha animada vai até 5 s: trecho maior é cortado.
  const clipSeconds = GOZAP
    ? Math.min(GOZAP_STICKER_SECONDS, clip?.seconds ?? GOZAP_STICKER_SECONDS)
    : Math.min(command === 'som' ? MAX_SOUND_SECONDS : MAX_SECONDS, clip?.seconds ?? DEFAULT_SECONDS);
  const cut = GOZAP && (clip?.seconds ?? 0) > GOZAP_STICKER_SECONDS;

  const started = performance.now();
  const delayMs = Date.now() - job.sentAt;
  const late = delayMs > LATE_MS;
  const steps: string[] = [];
  const context: ErrorContext = {
    comando: `!${command}`,
    origem: media ? (media.gif ? 'gif' : media.kind === 'image' ? 'foto' : 'vídeo') : `link ${link!.platform}`,
    tamanhoKB: media ? Math.round(media.fileLength / 1024) || undefined : undefined,
    conversa: isGroup(message.key.remoteJid) ? 'grupo' : 'privado',
    trecho: clip ? `${clip.start}s${clip.seconds ? `+${clip.seconds}s` : ''}` : undefined,
    tentativa: job.attempts > 1 ? job.attempts : undefined,
    atrasoMin: late ? Math.round(delayMs / 60_000) : undefined,
  };
  // Depois do tempo máximo o pedido já foi respondido com erro: nada mais é enviado para ele.
  let expired = false;
  void react(message, '⏳');

  const work = async () => {
    const fit = parseFit(text);
    let input: Buffer;
    // Quanto do início já foi pulado na origem (o link baixou só o trecho).
    let startOffset = 0;
    const t0 = performance.now();
    if (media) input = await download(media.message);
    else {
      const video = await linkDownload(link!, MAX_INPUT_BYTES, { start: clip?.start ?? 0, seconds: clipSeconds });
      input = video.buffer;
      if (video.startApplied) startOffset = clip?.start ?? 0;
    }
    steps.push(`${media ? 'baixar' : `link ${PLATFORM_NAME[link!.platform]}`} ${Math.round(performance.now() - t0)}ms`);
    const notices: string[] = late ? [LATE_TEXT] : [];

    if (media?.kind === 'image') {
      const result = await createStaticSticker(input, fit, STICKER_META);
      if (expired) return;
      await sendPlainSticker(message, result);
      if (command === 'som') notices.push('Foto não tem som 🙂 Mandei uma figurinha comum.');
      void react(message, '✅');
      if (notices.length) await reply(message, notices.join('\n'));
      stats.stickers++;
      log.ok(`${actor} usou ${name}`, [`foto · ${seconds(performance.now() - started)}`, late ? 'respondido com atraso' : ''].filter(Boolean).join(' · '));
      return;
    }

    const startSeconds = (clip?.start ?? 0) - startOffset;
    const onStep = DEBUG ? (step: string, ms: number) => steps.push(`${step} ${Math.round(ms)}ms`) : undefined;
    let result: StickerResult | undefined;
    let t1: number;
    let withSound = false;
    let soundIssue: string | undefined;
    if (gozap && command === 'som') {
      // GoZap: MP4 curto com o áudio; a própria GoZap monta a figurinha com som.
      const video = await createStickerVideo(input, { fit, startSeconds, maxSeconds: clipSeconds });
      if (expired) return;
      const clipText = clipNotice(video, startOffset, !!parsedClip, cut);
      if (clipText) notices.push(clipText);
      t1 = performance.now();
      const sound = await tryGozapSoundSticker(message, { gif: media?.gif ?? false }, video, context);
      withSound = sound.sent;
      soundIssue = sound.issue;
      if (sound.notice) notices.push(sound.notice);
    } else {
      // O áudio fica pronto bem antes da imagem: já começa a subir enquanto o vídeo é convertido.
      let uploadedAudio: UploadedAudio | undefined;
      const sound = command === 'som' && !gozap;
      result = await createAnimatedSticker(input, {
        fit, meta: STICKER_META, withAudio: sound, startSeconds, maxSeconds: clipSeconds, onStep,
        onAudio: sound ? audio => { uploadedAudio = uploadStickerAudio(socket, audio); uploadedAudio.catch(() => {}); } : undefined,
      });
      if (expired) return;
      const clipText = clipNotice(result, startOffset, !!parsedClip, cut);
      if (clipText) notices.push(clipText);
      t1 = performance.now();
      if (sound) {
        const attempt = await trySoundSticker(message, { gif: media?.gif ?? false }, result, uploadedAudio, context);
        withSound = attempt.sent;
        soundIssue = attempt.issue;
        if (attempt.notice) notices.push(attempt.notice);
      }
    }
    if (!withSound && (!result || result.soundOnly)) {
      // Foi feita nos limites da figurinha com som (até 30 s, 1 MB) e o som não pôde ir: a figurinha comum só
      // aceita 10 s e 500 KB, então converte de novo nesses limites.
      // (Na GoZap, é a primeira e única conversão em WebP, também em até 5 s.)
      result = await createAnimatedSticker(input, {
        fit, meta: STICKER_META, startSeconds, maxSeconds: Math.min(clipSeconds, MAX_SECONDS), onStep: gozap ? onStep : undefined,
      });
      if (expired) return;
      if (clipSeconds > MAX_SECONDS) notices.push(`Sem som a figurinha vai só até ${MAX_SECONDS} segundos.`);
    }
    if (!withSound) await sendPlainSticker(message, result!);
    steps.push(`enviar ${Math.round(performance.now() - t1)}ms`);
    void react(message, withSound ? '🔊' : '✅');
    if (notices.length) await reply(message, notices.join('\n'));
    stats.stickers++;
    log.ok(`${actor} usou ${name}`, [
      withSound ? 'com som' : `sem som${soundIssue ? ` (${soundIssue})` : ''}`,
      seconds(performance.now() - started),
      link ? `link ${PLATFORM_NAME[link.platform]}` : '',
      late ? 'respondido com atraso' : '',
    ].filter(Boolean).join(' · '));
    if (DEBUG && steps.length) log.detail(steps.join(' › '));
  };

  try {
    await withTimeout(work(), JOB_TIMEOUT_MS);
  } catch (error) {
    if (error instanceof TimeoutError) expired = true;
    // GoZap fora do ar (nada foi enviado): o pedido fica guardado e é refeito mais tarde, sem resposta de erro.
    if (!expired && gozap && error instanceof GozapError && error.retryable && (job.deferrals ?? 0) < MAX_DEFERRALS) {
      const delay = deferJob(job);
      log.warn(`${actor} usou ${name}`, `GoZap fora do ar (${technicalText(error)}) · tento de novo em ${seconds(delay)}`);
      void react(message, '🕒');
      return;
    }
    stats.failures++;
    const { user, footer } = reportError(error, name,
      { actor, context: { ...context, segundos: Math.round((performance.now() - started) / 1000) } });
    void react(message, '❌');
    await reply(message, `${late ? `${LATE_TEXT}\n` : ''}${user}\n${footer}`);
  }
}

/** Quantas vezes um pedido é adiado por a GoZap estar fora do ar, antes de responder com erro. */
const MAX_DEFERRALS = 6;
/** Pedidos adiados (continuam em dados/pedidos.json até serem refeitos). */
const deferred = new Set<string>();

/** Guarda o pedido e o põe na fila de novo mais tarde (30 s, 1 min, 2 min... até 10 min). Devolve a espera. */
function deferJob(job: PendingJob): number {
  job.deferrals = (job.deferrals ?? 0) + 1;
  job.attempts--; // não foi queda do bot: não conta para o "travou"
  deferred.add(job.id);
  pending.save(job);
  const delay = Math.min(10 * 60_000, 30_000 * 2 ** (job.deferrals - 1));
  setTimeout(() => {
    deferred.delete(job.id);
    if (stopping) return; // fica em dados/pedidos.json e é retomado ao reabrir
    if (enqueue(job).status === 'refused') pending.remove(job.id);
  }, delay);
  return delay;
}

/** Põe um pedido na fila (e no disco, para sobreviver a quedas). */
function enqueue(job: PendingJob, actor?: string): AddResult {
  const message = job.message;
  const result = queue.add({ id: job.id, chat: message.key.remoteJid!, person: personOf(message) }, async () => {
    job.attempts++;
    pending.save(job);
    try { await handle(job); } finally { if (!deferred.has(job.id)) pending.remove(job.id); }
  });
  if (result.status === 'refused') {
    void refusalNotice(message, result.reason);
    if (actor && result.reason !== 'repetido') log.warn(`${actor} usou ${commandName(job.command)}`, {
      pessoa: 'já tinha pedidos na fila', conversa: 'muitos pedidos desta conversa na fila', cheia: 'fila cheia',
    }[result.reason]);
    return result;
  }
  pending.save(job);
  if (result.status === 'waiting') void react(message, '🕒');
  return result;
}

async function refusalNotice(message: WAMessage, reason: RefusalReason): Promise<void> {
  const person = personOf(message), chat = message.key.remoteJid!;
  if (reason === 'pessoa') await notice(message, `fila-pessoa|${person}`, 'Você já tem pedidos na fila. Espere eles saírem e mande de novo.');
  else if (reason === 'conversa') await notice(message, `fila-conversa|${chat}`, 'Já tem muitos pedidos desta conversa na fila. Esperem sair alguns e mandem de novo.');
  else if (reason === 'cheia') await notice(message, `fila-cheia|${person}`, 'Estou com muitos pedidos agora. Tente de novo em um minuto.');
}

/** Pedidos que ficaram de antes de uma queda ou atualização (lidos ao abrir, retomados ao conectar). */
let savedJobs: PendingJob[] = [];

function resumePending(): void {
  const jobs = savedJobs;
  savedJobs = [];
  let resumed = 0;
  for (const job of jobs) {
    if (Date.now() - job.sentAt > MAX_AGE_MINUTES * 60_000) { pending.remove(job.id); continue; }
    if (job.attempts >= 2) {
      // Começou duas vezes e o bot caiu nas duas: desiste, para não ficar num ciclo de quedas.
      pending.remove(job.id);
      const { footer } = reportError(new Error('O pedido começou duas vezes e o bot caiu nas duas.'), commandName(job.command),
        { context: { comando: commandName(job.command) }, code: 'TRAVOU' });
      void reply(job.message, `Não consegui fazer esse pedido: ele travou o bot, então desisti dele. Tente com outro arquivo. ${footer}`);
      continue;
    }
    if (enqueue(job).status === 'refused') pending.remove(job.id);
    else resumed++;
  }
  if (resumed) log.info(`retomando ${resumed} pedido(s) que ficaram pela metade`);
}

// ---------------------------------------------------------------- atualização automática

type UpdateOutcome = Exclude<UpdateCheck, { status: 'available' }>
  | { status: 'updated'; from: string; to: string; dependencies: boolean };

/** Confere o GitHub e, se houver versão nova, espera os pedidos em andamento e instala. */
async function runUpdate(): Promise<UpdateOutcome> {
  let check: UpdateCheck;
  try { check = await checkForUpdate(); }
  catch (error) { return { status: 'skipped', reason: `não consegui conferir agora (${error instanceof Error ? error.message : String(error)})` }; }
  if (check.status !== 'available') return check;
  const { plan } = check;
  updating = true;
  log.update(`versão nova ${plan.current} → ${plan.latest}`, 'terminando os pedidos em andamento...');
  await Promise.race([queue.idle(), wait(4 * 60_000)]);
  try {
    const { dependencies } = await plan.apply();
    log.update(`atualizado para ${plan.latest}`, plan.changes ? `${plan.changes} mudança(s)` : undefined);
    return { status: 'updated', from: plan.current, to: plan.latest, dependencies };
  } catch (error) {
    updating = false;
    logError('a atualização falhou', error, technicalText(error));
    return { status: 'skipped', reason: 'a atualização falhou no meio (o motivo está no terminal do bot)' };
  }
}

/** Fecha a conexão e reabre o bot com a versão nova. */
async function restartAfterUpdate(dependencies: boolean): Promise<void> {
  stopping = true;
  clearTimeout(reconnectTimer);
  clearTimeout(updateTimer);
  // Solta o teclado para a versão nova (no caminho sem inicializador, ela roda como filha deste processo).
  detachPrompt();
  process.stdin.pause();
  await wait(1500); // deixa as últimas respostas saírem
  socket?.end(undefined);
  gozap?.stop();
  log.update('reabrindo na versão nova...');
  if (process.env.BOT_LAUNCHER === '1') process.exit(dependencies ? EXIT_RESTART_INSTALL : EXIT_RESTART);
  // Aberto por um "npm start" de antes do inicializador: abre o inicializador aqui mesmo, no mesmo terminal.
  const child = spawn(process.execPath, [join(ROOT, 'scripts', 'iniciar-bot.mjs'), ...(dependencies ? ['--instalar'] : [])],
    { cwd: ROOT, stdio: 'inherit' });
  child.on('exit', code => process.exit(code ?? 0));
}

/** Dá para digitar comandos na janela do bot (só quando ela é um terminal de verdade). */
const TERMINAL = !!process.stdin.isTTY && !!process.stdout.isTTY;
let terminalInput: Interface | undefined;
/** Última versão nova já avisada no terminal (com a automática desligada), para não repetir o aviso. */
let announcedVersion = '';

/** A automática já conferiu ao abrir (antes de conectar): a próxima conferência fica para daqui a 6 horas. */
let checkedAtStartup = false;

/**
 * Com a automática ligada, confere ao abrir, antes de conectar ao WhatsApp: se houver versão nova, instala e reabre,
 * e o bot já começa nela. Se o GitHub não responder logo, segue com a versão atual.
 */
async function updateAtStartup(): Promise<void> {
  if (!autoUpdate) return;
  checkedAtStartup = true;
  const update = runUpdate();
  const outcome = await Promise.race([update, wait(30_000).then(() => undefined)]);
  if (!outcome) {
    // Segue conectando; se a resposta chegar depois e houver versão nova, instala e reabre do mesmo jeito.
    log.warn('o GitHub não respondeu a tempo', 'sigo na versão atual e confiro de novo depois');
    void update.then(late => late.status === 'updated' ? restartAfterUpdate(late.dependencies) : undefined);
    return;
  }
  if (outcome.status === 'updated') { await restartAfterUpdate(outcome.dependencies); return new Promise(() => {}); }
  if (outcome.status === 'skipped') log.warn('atualização automática pulada', outcome.reason);
}

/**
 * Conferência a cada 6 horas (a primeira 1 minuto depois de conectar, se não conferiu ao abrir). Com a automática
 * ligada, instala; desligada, só avisa no terminal que saiu versão nova.
 */
function scheduleUpdates(): void {
  if (updateTimer) return;
  const tick = async () => {
    if (updating || stopping) return;
    if (!autoUpdate) {
      const check = await checkForUpdate().catch(() => undefined);
      if (check?.status === 'available' && check.plan.latest !== announcedVersion) {
        announcedVersion = check.plan.latest;
        log.update(`saiu a versão ${check.plan.latest}`, `para instalar: ${TERMINAL ? 'digite atualizar' : 'mande !atualizar ao bot'}`);
      }
      return;
    }
    const outcome = await runUpdate();
    if (outcome.status === 'updated') await restartAfterUpdate(outcome.dependencies);
    else if (outcome.status === 'skipped') log.warn('atualização automática pulada', outcome.reason);
  };
  updateTimer = setTimeout(() => {
    void tick();
    updateTimer = setInterval(() => { void tick(); }, UPDATE_INTERVAL_MS);
  }, checkedAtStartup ? UPDATE_INTERVAL_MS : 60_000);
}

/**
 * Executa "atualizar", "atualizar on" ou "atualizar off", vindo do WhatsApp ou do terminal.
 * `say` recebe o texto com *negrito* do WhatsApp; `mark` põe a reação na mensagem, quando há uma.
 */
async function updateAction(action: UpdateAction, say: (text: string) => Promise<void>, mark: (emoji: string) => Promise<void> = async () => {}): Promise<void> {
  if (action !== 'agora') {
    autoUpdate = action === 'ligar';
    const saved = await saveEnvSetting('AUTO_UPDATE', String(autoUpdate)).then(() => true,
      error => { log.warn('não consegui gravar no .env', technicalText(error)); return false; });
    await say((autoUpdate
      ? 'Atualização automática *ligada*. Confiro se há versão nova a cada 6 horas.'
      : 'Atualização automática *desligada*. Para atualizar uma vez, use *!atualizar*. Para ligar de novo, *!atualizar on*.') +
      (saved ? '' : '\n(Não consegui gravar no arquivo .env, então isso vale só até o bot reiniciar.)'));
    return;
  }
  if (updating) { await say('Já estou me atualizando. Volto em instantes.'); return; }
  await mark('⏳');
  const outcome = await runUpdate();
  if (outcome.status === 'updated') {
    await mark('✅');
    await say(`Atualizei o bot (${outcome.from} → ${outcome.to}). Reiniciando, volto em alguns segundos.`);
    await restartAfterUpdate(outcome.dependencies);
    return;
  }
  await mark(outcome.status === 'current' ? '✅' : '❌');
  await say(outcome.status === 'current'
    ? `O bot já está na versão mais nova (${outcome.version}). Atualização automática: *${autoUpdate ? 'ligada' : 'desligada'}*.`
    : `Não atualizei: ${outcome.reason}.`);
}

async function handleUpdateCommand(text: string, message: WAMessage, actor: string): Promise<void> {
  if (!(await isAdmin(message))) {
    log.warn(`${actor} tentou !atualizar`, 'só quem cuida do bot pode');
    await reply(message, 'Só quem cuida do bot pode usar o *!atualizar*.');
    return;
  }
  const action = parseUpdateAction(text);
  log.info(`${actor} usou ${text.trim().split(/\s+/).slice(0, 2).join(' ')}`);
  if (!action) { await reply(message, 'Use *!atualizar* para atualizar agora, ou *!atualizar off* / *!atualizar on* para a atualização automática.'); return; }
  await updateAction(action, text => reply(message, text), emoji => react(message, emoji));
}

const WINDOW_HELP = [
  '*status*             como o bot está: conexão, fila, versão, contagem',
  '*atualizar*          procura e instala a versão nova agora',
  '*atualizar off / on* desliga ou liga a atualização automática',
  '*erros*              últimos erros   ·   *erros <ref>* detalhes de um',
  '*limpar*             limpa a tela',
  '*sair*               desliga o bot (o mesmo que Ctrl + C)',
].join('\n');

const row = (name: string, value: string) => `*${name}*${' '.repeat(Math.max(1, 13 - name.length))}${value}`;

function allowSummary(): string {
  const { phones, groups, contacts: withContacts, everyone } = ALLOW_FILE.get();
  const parts = [everyone && 'todos', phones.size && `${phones.size} número(s) (com variantes)`,
    groups.size && `${groups.size} grupo(s)`, withContacts && `contatos (${contacts.size} salvos)`].filter(Boolean);
  return parts.length ? parts.join(' · ') : 'só o dono';
}

/** Resumo do "status": tudo que não precisa ficar o tempo todo na tela. */
function statusText(): string {
  return [
    row('Conexão', `${GOZAP ? 'GoZap · ' : ''}${online ? 'online' : 'reconectando'} · aberto há ${formatAge(Math.round((Date.now() - stats.since) / 1000))}`),
    row('Feitas', `${stats.stickers} figurinha(s) · ${stats.failures} erro(s) desde que abriu`),
    row('Fila', `${queue.runningCount} fazendo · ${queue.waitingCount} esperando · até ${MAX_PARALLEL} ao mesmo tempo, ${MAX_PENDING} no total`),
    row('Quem usa', `${allowSummary()} em ${ALLOW_FILE.file}${ALLOWED.size ? ` + ${ALLOWED_LIST.length} do ALLOWED_NUMBERS` : ''}` +
      `${ADMIN.size ? ` · ${ADMIN_LIST.length} dono(s) no ADMIN_NUMBERS` : ''}`),
    row('Atualização', autoUpdate ? 'automática (ao abrir e a cada 6 h)' : 'desligada (digite atualizar para instalar)'),
    row('Versão', `${VERSION} · Node ${process.versions.node} · FFmpeg ${FFMPEG_VERSION ?? 'não encontrado'}`),
    row('Pendentes', `${pending.size} pedido(s) salvos em ${DATA_DIR}${DEBUG ? ' · log detalhado ligado' : ''}`),
  ].join('\n');
}

function showOnline(text = 'bot iniciado · ouvindo comandos'): void {
  log.online(paint.bold(text));
  log.detail(`WhatsApp: !som · !fig · !ajuda      nesta janela: ${TERMINAL ? 'digite ajuda' : 'Ctrl + C para sair'}`);
}

/** Comandos digitados na janela do bot, no prompt "›" (com ou sem "!"). */
function listenTerminal(): void {
  if (!TERMINAL || terminalInput) return;
  const rl = createInterface({ input: process.stdin, output: process.stdout, terminal: true, historySize: 50 });
  terminalInput = rl;
  // Com o prompt ativo, o Ctrl + C chega por aqui.
  rl.on('SIGINT', () => { void shutdown('SIGINT'); });
  rl.on('line', line => {
    const [name = '', arg] = line.trim().replace(/^!/, '').toLowerCase().split(/\s+/);
    if (!name) rl.prompt();
    else if (name === 'status') log.block(statusText());
    else if (['ajuda', 'help', 'comandos', '?'].includes(name)) log.block(WINDOW_HELP);
    else if (['limpar', 'cls', 'clear'].includes(name)) { header(VERSION); showOnline('online · ouvindo comandos'); }
    else if (['sair', 'exit', 'quit'].includes(name)) void shutdown('sair');
    else if (['erros', 'erro', 'logs'].includes(name)) log.block(errorsText(arg).replace(/!erros/g, 'erros'));
    else if (['atualizar', 'update'].includes(name)) {
      const action = parseUpdateAction(`!atualizar ${arg ?? ''}`);
      if (!action) log.info('use: atualizar · atualizar off · atualizar on');
      else updateAction(action, async message => log.update(message.replace(/\*/g, ''))).catch(error => logError('falha ao atualizar', error, technicalText(error)));
    } else log.info(`não conheço "${name}"`, 'digite ajuda para ver os comandos');
  });
  attachPrompt(rl);
}

const formatAge = (s: number) => s < 60 ? `${s} s` : s < 3600 ? `${Math.round(s / 60)} min` : `${(s / 3600).toFixed(1).replace('.', ',')} h`;

/** DEBUG: uma linha curta por mensagem recebida (sem conteúdo nem números). Respostas do próprio bot ficam de fora. */
function logArrival(type: string, message: WAMessage): void {
  const content = normalizeMessageContent(message.message);
  const command = parseCommand(messageText(content));
  if (!content || (message.key.fromMe && !command)) return;
  const kinds = Object.keys(content).filter(k => k !== 'messageContextInfo').map(k => k.replace(/Message$/, '')).join(', ');
  const age = message.messageTimestamp ? Math.round(Date.now() / 1000 - Number(message.messageTimestamp)) : undefined;
  log.debug(`chegou ${command ? `!${command}` : 'mensagem'} · ${kinds} · ${isGroup(message.key.remoteJid) ? 'grupo' : 'privado'}` +
    `${message.key.fromMe ? ' · do número do bot' : ''}${age !== undefined ? ` · há ${formatAge(Math.max(0, age))}` : ''}${type === 'append' ? ' · append' : ''}`);
}

async function onMessage(message: WAMessage): Promise<void> {
  if (!message.message || message.key.remoteJid === 'status@broadcast') return;
  const sentAt = Number(message.messageTimestamp ?? 0) * 1000;
  // Ao voltar de uma queda, responde o que chegou nas últimas horas (MAX_MESSAGE_AGE_MINUTES); o resto é velho demais.
  if (sentAt && Date.now() - sentAt > MAX_AGE_MINUTES * 60_000) return;
  const text = messageText(normalizeMessageContent(message.message));
  const command = parseCommand(text);
  if (!command || !firstTime(message)) return;
  if (!(await allowed(message))) return;
  const actor = await who(message);
  const name = commandName(command);
  if (command === 'atualizar') { await handleUpdateCommand(text, message, actor); return; }
  if (command === 'erros') { await handleErrorsCommand(text, message, actor); return; }
  if (updating) {
    if (await notice(message, `atualizando|${personOf(message)}`, 'Estou instalando uma versão nova do bot. Mande de novo daqui a um minuto.'))
      log.info(`${actor} usou ${name}`, 'pedi para mandar de novo depois da atualização');
    return;
  }

  // Anti-flood: limite de comandos por pessoa e por grupo (quem cuida do bot não entra no limite).
  const owner = await isAdmin(message);
  const jid = message.key.remoteJid!;
  if (!owner) {
    const person = personOf(message);
    if (!personLimiter.hit(person)) {
      if (await notice(message, `flood-pessoa|${person}`, 'Calma 🙂 Você mandou muitos pedidos seguidos. Espere um minuto e tente de novo.'))
        log.warn(`${actor} mandou pedidos demais`, 'pedi para esperar um minuto (o resto do minuto é ignorado)');
      return;
    }
    if (isGroup(jid) && !groupLimiter.hit(jid)) {
      if (await notice(message, `flood-grupo|${jid}`, 'Muitos pedidos neste grupo agora. Esperem um minuto e mandem de novo.'))
        log.warn(`${await groupName(jid)} mandou pedidos demais`, 'pedi para esperarem um minuto');
      return;
    }
  }
  if (command === 'ajuda') {
    log.info(`${actor} usou !ajuda`);
    await reply(message, owner ? `${HELP}\n\n${ADMIN_HELP_TEXT}` : HELP);
    return;
  }
  // Orientação (sem mídia, tempo errado...) sai na hora, sem passar pela fila.
  const problem = requestProblem(command, text, message);
  if (problem) {
    log.info(`${actor} usou ${name}`, /16 MB/.test(problem) ? 'arquivo grande demais' : /tempo|trecho/i.test(problem) ? 'tempo inválido' : 'sem mídia · mandei como usar');
    await reply(message, problem);
    return;
  }
  enqueue({ id: messageId(message), command, text, message: slimMessage(message), sentAt: sentAt || Date.now(), attempts: 0 }, actor);
}

/** Texto do !erros: lista dos últimos, ou os detalhes de um pela referência. */
function errorsText(ref: string | undefined): string {
  if (!ref) return formatErrorList(errorLog.list(10));
  const entry = errorLog.find(ref);
  return entry ? formatErrorDetail(entry) : `Não achei o erro "${ref}". Mande *!erros* para ver os últimos.`;
}

async function handleErrorsCommand(text: string, message: WAMessage, actor: string): Promise<void> {
  if (!(await isAdmin(message))) {
    log.warn(`${actor} tentou !erros`, 'só quem cuida do bot pode');
    await reply(message, 'Só quem cuida do bot pode usar o *!erros*.');
    return;
  }
  log.info(`${actor} usou !erros`);
  await reply(message, errorsText(commandArgument(text)));
}

// ---------------------------------------------------------------- conexão

const pairingAsked = new WeakSet<WASocket>();
/** Pede ao WhatsApp o código de 8 caracteres para conectar pelo número (uma vez por conexão) e mostra na janela. */
async function showPairingCode(current: WASocket): Promise<boolean> {
  if (pairingAsked.has(current)) return true;
  pairingAsked.add(current);
  try {
    const code = await current.requestPairingCode(PAIRING_NUMBER);
    qrShown = true;
    header(VERSION);
    lines(`${paint.bold('Conecte o WhatsApp do bot pelo código')}\n` +
      `No celular: Configurações › Aparelhos conectados › Conectar um aparelho\n` +
      `› ${paint.bold('Conectar com número de telefone')} e digite:\n\n` +
      `      ${paint.bold(`${code.slice(0, 4)}-${code.slice(4)}`)}\n\n` +
      paint.gray(`Número do bot: ${formatPhone(PAIRING_NUMBER)} (PAIRING_NUMBER no .env). O código vale por poucos minutos;\nse expirar, aparece outro aqui.`) + '\n');
    return true;
  } catch (error) {
    log.warn('não consegui gerar o código de conexão', `${technicalText(error)} · confira o PAIRING_NUMBER no .env; vou mostrar o QR`);
    return false;
  }
}

/** Mostra o QR de vinculação: na janela e na página local. */
function showQr(qr: string): void {
  setQr(qr);
  startQrPage(QR_PORT, { open: process.env.ABRIR_QR === 'true' });
  // Tela limpa a cada QR novo (ele muda a cada ~20 s): só o cabeçalho, a instrução e o QR.
  qrShown = true;
  header(VERSION);
  lines(`${paint.bold('Conecte o WhatsApp do bot')}\n` +
    `No celular: Configurações › Aparelhos conectados › Conectar um aparelho\n` +
    `e escaneie o QR abaixo ${paint.gray(`(ou abra http://localhost:${QR_PORT})`)}\n`);
  qrcode.generate(qr, { small: true }, code => lines(code));
}

const isWAVersion = (value: unknown): value is WAVersion =>
  Array.isArray(value) && value.length === 3 && value.every(part => Number.isInteger(part));

/**
 * Versão do WhatsApp Web para o handshake. O servidor recusa versões aposentadas (405 "Connection Failure"), então a
 * atual é buscada a cada conexão. Sem resposta confiável (isLatest), usa a última que deu certo ou a embutida no Baileys.
 */
async function waVersion(): Promise<WAVersion> {
  const latest = await fetchLatestWaWebVersion({ signal: AbortSignal.timeout(10_000) }).catch(() => undefined);
  if (latest?.isLatest) {
    writeJson(WA_VERSION_FILE, latest.version);
    return latest.version;
  }
  const saved = readJson<unknown>(WA_VERSION_FILE, null);
  if (isWAVersion(saved)) {
    log.warn('não consegui buscar a versão do WhatsApp', 'usando a última que funcionou');
    return saved;
  }
  log.warn('não consegui buscar a versão do WhatsApp', 'usando a versão embutida no Baileys');
  return DEFAULT_CONNECTION_CONFIG.version;
}

async function connect(): Promise<void> {
  await mkdir(AUTH_DIR, { recursive: true });
  const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  const version = await waVersion();
  // A busca leva alguns segundos: se o bot foi desligado enquanto isso, não abre a conexão.
  if (stopping) return;
  const current = makeWASocket({ auth: state, version, logger, markOnlineOnConnect: false, syncFullHistory: false });
  socket = current;
  current.ev.on('creds.update', () => { saveCreds().catch(error => logError('não consegui salvar a sessão do WhatsApp', error, technicalText(error))); });
  current.ev.on('connection.update', ({ connection, lastDisconnect, qr }) => {
    if (qr) {
      if (PAIRING_NUMBER) void showPairingCode(current).then(shown => { if (!shown && socket === current) showQr(qr); });
      else showQr(qr);
    }
    if (connection === 'open') {
      reconnectAttempt = 0;
      markConnected();
      online = true;
      if (connectedOnce) log.ok('conectado de novo');
      else {
        connectedOnce = true;
        if (qrShown) header(VERSION); // tira o QR da tela
        showOnline();
      }
      scheduleUpdates();
      listenTerminal();
      resumePending();
      current.groupFetchAllParticipating().then(all => rememberGroups(Object.values(all)))
        .catch(error => logError('não consegui listar os grupos', error, technicalText(error)));
    }
    if (connection === 'close' && !stopping && socket === current) {
      const status = (lastDisconnect?.error as { output?: { statusCode?: number } } | undefined)?.output?.statusCode;
      // Problemas que reabrir não resolve: registra e sai com código 1 (o inicializador não reabre).
      const fatal = status === DisconnectReason.loggedOut
        ? { code: 'SESSAO-DESCONECTADA', text: `O celular desconectou o bot. Apague a pasta "${AUTH_DIR}" e rode de novo para gerar outro QR.` }
        : status === DisconnectReason.connectionReplaced
          ? { code: 'SESSAO-DUPLICADA', text: 'Outra cópia do bot abriu esta mesma sessão. Feche a outra antes de rodar esta.' }
          : status === DisconnectReason.forbidden
            ? { code: 'NUMERO-BLOQUEADO', text: 'O WhatsApp recusou a conexão (403). O número pode ter sido bloqueado.' }
            : undefined;
      if (fatal) {
        const entry = errorLog.record(lastDisconnect?.error ?? new Error(fatal.text), 'conexão', { status }, { code: fatal.code });
        detachPrompt();
        logError(fatal.text, undefined, `erro ${fatal.code} · ref ${entry.ref}`);
        process.exit(1);
      }
      const delay = status === DisconnectReason.restartRequired ? 500 : Math.min(60_000, 1000 * 2 ** Math.min(reconnectAttempt++, 6));
      online = false;
      // "restartRequired" é a troca normal de conexão logo depois de escanear o QR: não é queda.
      if (status !== DisconnectReason.restartRequired)
        log.warn(`conexão caiu${status ? ` (código ${status})` : ''} · tentando de novo em ${seconds(delay)}`,
          reconnectAttempt > 3 ? 'confira a internet; o que chegar nesse tempo será respondido quando voltar' : undefined);
      clearTimeout(reconnectTimer);
      reconnectTimer = setTimeout(() => { connect().catch(error => logError('falha ao reconectar', error, technicalText(error))); }, delay);
    }
  });
  current.ev.on('contacts.upsert', list => { void rememberContacts(list); });
  current.ev.on('contacts.update', list => { void rememberContacts(list); });
  current.ev.on('messaging-history.set', ({ contacts: list }) => { if (list?.length) void rememberContacts(list); });
  current.ev.on('groups.upsert', list => rememberGroups(list));
  current.ev.on('groups.update', list => rememberGroups(list));
  current.ev.on('messages.upsert', ({ messages, type }) => {
    for (const message of messages) {
      if (DEBUG) logArrival(type, message);
      if (type !== 'notify' && type !== 'append') continue;
      onMessage(message).catch(error => reportError(error, 'ler mensagem'));
    }
  });
}

/** Mensagem que chegou pela busca no /message/find → o mesmo caminho das do Baileys. */
function onGozapMessage(m: GozapMessage): void {
  // O que a própria instância mandou (as respostas do bot, inclusive) nunca é tratado: evita laço.
  if (m.fromMe || m.chat === 'status@broadcast') return;
  if (m.isGroup && m.chatName) rememberGroups([{ id: m.chat, subject: m.chatName }]);
  const message = toWAMessage(m);
  if (DEBUG) logArrival('notify', message);
  onMessage(message).catch(error => reportError(error, 'ler mensagem'));
}

// Busca no /message/find: o aviso do SSE espera 300 ms para juntar avisos seguidos; a rede de segurança roda a cada 15 s.
const FIND_DEBOUNCE_MS = 300;
const FIND_EVERY_MS = 15_000;
/** Cada busca começa 2 min antes da última bem-sucedida: a sobreposição cobre o que chegou enquanto a busca rodava. */
const FIND_OVERLAP_MS = 2 * 60_000;
let findTimer: ReturnType<typeof setTimeout> | undefined;
let findRunning = false;
let findAgain = false;
let findFailing = false;
/** Início da última busca bem-sucedida (undefined: ainda não houve). */
let lastFindAt: number | undefined;
/** IDs já entregues pela busca, com a hora da mensagem: a sobreposição entre buscas não entrega duas vezes. */
const delivered = new Map<string, number>();

/** Um aviso (do SSE, ao reconectar ou da rede de segurança): a busca roda daqui a pouco. */
function askForMessages(): void {
  findTimer ??= setTimeout(() => { findTimer = undefined; void findMessages(); }, FIND_DEBOUNCE_MS);
}

/** Busca no /message/find o que chegou desde a última busca bem-sucedida. Uma por vez; aviso durante a busca faz rodar mais uma no fim. */
async function findMessages(): Promise<void> {
  if (findRunning) { findAgain = true; return; }
  findRunning = true;
  const startedAt = Date.now();
  // Primeira busca: MAX_MESSAGE_AGE_MINUTES. Falha não avança o marco, então a próxima pega o mesmo trecho.
  const since = lastFindAt === undefined ? startedAt - MAX_AGE_MINUTES * 60_000 : lastFindAt - FIND_OVERLAP_MS;
  try {
    const messages = await gozap!.recent(since);
    for (const [id, at] of delivered) if (at < since) delivered.delete(id);
    for (const m of messages) {
      if (delivered.has(m.id)) continue;
      delivered.set(m.id, m.timestamp);
      onGozapMessage(m);
    }
    lastFindAt = startedAt;
    if (findFailing) { findFailing = false; log.ok('a GoZap voltou a responder às buscas de mensagens'); }
    if (DEBUG) log.debug(`busca: ${messages.length} mensagem(ns) desde ${new Date(since).toLocaleTimeString('pt-BR')}`);
  } catch (error) {
    // Aviso só na primeira falha seguida, e de novo quando voltar: não um a cada 15 s.
    if (!findFailing) log.warn('não consigo buscar as mensagens na GoZap', `${technicalText(error)} · tento de novo a cada ${FIND_EVERY_MS / 1000} s`);
    findFailing = true;
  } finally {
    findRunning = false;
  }
  if (findAgain) { findAgain = false; void findMessages(); }
}

/**
 * Modo GoZap: o SSE só avisa que chegou mensagem (e reconectando sozinho). Quem traz o conteúdo é a busca no
 * /message/find, que também roda a cada 15 s, com o SSE caído ou não.
 */
function connectGozap(): void {
  setInterval(() => void findMessages(), FIND_EVERY_MS);
  void gozap!.listen({
    onOpen: () => {
      online = true;
      if (connectedOnce) log.ok('conectado de novo à GoZap');
      else {
        connectedOnce = true;
        showOnline('bot iniciado (GoZap) · ouvindo comandos');
      }
      scheduleUpdates();
      listenTerminal();
      resumePending();
      askForMessages();
    },
    onArrival: askForMessages,
    onDown: (error, delayMs) => {
      if (stopping) return;
      online = false;
      if (error instanceof GozapError && error.status === 401) {
        const entry = errorLog.record(error, 'conexão GoZap', { status: 401 }, { code: 'GOZAP-TOKEN' });
        logError('a GoZap recusou o token (401) · confira GOZAP_TOKEN no .env', undefined, `erro GOZAP-TOKEN · ref ${entry.ref} · tento de novo em ${seconds(delayMs)}`);
      } else log.warn(`GoZap: conexão caiu (${technicalText(error)}) · tentando de novo em ${seconds(delayMs)}`,
        delayMs >= 30_000 ? 'as mensagens novas continuam sendo buscadas a cada 15 s' : undefined);
    },
  });
}

async function shutdown(signal: string): Promise<void> {
  if (stopping) return;
  stopping = true;
  detachPrompt();
  log.info(queue.size ? 'desligando · terminando o que está em andamento (até 15 s)...' : 'desligando...');
  clearTimeout(reconnectTimer);
  await Promise.race([queue.idle(), wait(15_000)]);
  socket?.end(undefined);
  gozap?.stop();
  log.ok(signal === 'SIGTERM' ? 'bot desligado' : 'bot desligado · até logo!');
  process.exit(0);
}

process.on('SIGINT', () => { void shutdown('SIGINT'); });
process.on('SIGTERM', () => { void shutdown('SIGTERM'); });
// Erro solto numa promessa: registra e segue. Exceção não tratada: o estado pode estar quebrado, então registra
// e sai com o código de queda; o inicializador reabre o bot e os pedidos salvos em dados/ são retomados.
process.on('unhandledRejection', error => { reportError(error, 'processo (promessa sem tratamento)'); });
process.on('uncaughtException', error => {
  const entry = errorLog.record(error, 'processo (queda)');
  detachPrompt();
  logError(`o bot caiu  ${entry.code} · ref ${entry.ref}`, error, technicalText(error));
  process.exit(EXIT_CRASH);
});

// ---------------------------------------------------------------- abertura

let connectedOnce = false;
let qrShown = false;
let online = false;
const VERSION = installedVersion();

/** Aviso no topo quando o inicializador reabriu o bot (depois de atualizar ou de uma queda). */
function reopenNote(): string | undefined {
  if (process.env.BOT_REOPENED === 'atualizacao') return paint.cyan('↑ atualizado agora');
  if (process.env.BOT_REOPENED === 'queda') {
    const last = errorLog.list(1)[0];
    return paint.yellow(`↻ reaberto depois de uma queda${last ? ` · digite erros ${last.ref} para ver o motivo` : ''}`);
  }
  return undefined;
}

header(VERSION, reopenNote());
const [problems, FFMPEG_VERSION] = await Promise.all([checkTools(), ffmpegVersion()]);
for (const warning of allowedNumberWarnings(ALLOWED_LIST)) log.warn('ALLOWED_NUMBERS', warning);
if (allowSummary() === 'só o dono' && !ALLOWED.size) log.warn(`ninguém liberado além do dono`, `ponha números, grupos ou "contatos" em ${ALLOW_FILE.file}`);
if (problems.length) {
  log.fail('o bot não pode começar');
  lines(`${problems.map(p => `  - ${p}`).join('\n')}\n\n  Instale um FFmpeg completo:\n` +
    '  Windows: winget install Gyan.FFmpeg · Linux: sudo apt install ffmpeg · macOS: brew install ffmpeg');
  process.exit(1);
}
if (GOZAP && !gozap) {
  log.fail('o bot não pode começar', 'TRANSPORTE=gozap precisa de GOZAP_URL e GOZAP_TOKEN no .env');
  process.exit(1);
}
status(false, GOZAP ? 'conectando à GoZap...' : 'conectando...');
savedJobs = pending.load();
for (const job of savedJobs) handled.add(job.id); // se o WhatsApp entregar a mesma mensagem de novo, não faz duas vezes
await updateAtStartup();
// GoZap: nenhum socket do Baileys é aberto.
if (gozap) connectGozap();
else await connect();
