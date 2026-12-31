/**
 * Quem pode usar o bot: arquivo `dados/liberados.txt` (ou LIBERADOS_FILE), lido de novo sempre que muda
 * (sem reiniciar). Uma entrada por linha, `#` = comentário:
 *   5511999998888          número (DDI + DDD + número; com/sem o 55 ou o 9 também vale)
 *   120363...@g.us         grupo: qualquer pessoa nele pode usar (os JIDs ficam em dados/grupos.json)
 *   contatos               qualquer número salvo na agenda do dono (dados/contatos.json)
 *   todos                  qualquer pessoa, no privado e em qualquer grupo
 * Arquivo ausente ou vazio = só o próprio número do bot. A administração (ADMIN_NUMBERS) não passa por aqui.
 */
import { mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { phoneVariants } from './commands.js';

export type AllowEntries = { phones: Set<string>; groups: Set<string>; contacts: boolean; everyone: boolean };

export function parseAllowList(text: string): AllowEntries {
  const entries: AllowEntries = { phones: new Set(), groups: new Set(), contacts: false, everyone: false };
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/#.*/, '').trim().toLowerCase();
    if (!line) continue;
    if (line === 'todos') entries.everyone = true;
    else if (line === 'contatos') entries.contacts = true;
    else if (line.endsWith('@g.us')) entries.groups.add(line);
    else for (const variant of phoneVariants(line)) entries.phones.add(variant);
  }
  return entries;
}

/** O arquivo de liberados, relido só quando a data de modificação muda. */
export class AllowFile {
  private mtime = -1;
  private entries: AllowEntries = parseAllowList('');

  constructor(readonly file: string) {}

  get(): AllowEntries {
    let mtime: number;
    try { mtime = statSync(this.file).mtimeMs; } catch { mtime = 0; }
    if (mtime !== this.mtime) {
      this.mtime = mtime;
      try { this.entries = parseAllowList(mtime ? readFileSync(this.file, 'utf8') : ''); } catch { this.entries = parseAllowList(''); }
    }
    return this.entries;
  }
}

/** Grava JSON de forma atômica (temporário + renomear). Sem disco: segue sem persistir. */
export function writeJson(file: string, data: unknown): void {
  try {
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(`${file}.tmp`, JSON.stringify(data, null, 2));
    renameSync(`${file}.tmp`, file);
  } catch { /* sem disco */ }
}

export function readJson<T>(file: string, fallback: T): T {
  try { return JSON.parse(readFileSync(file, 'utf8')) as T; } catch { return fallback; }
}

/** Contatos salvos na agenda do dono (só os números, ou o @lid quando não deu para descobrir o número). */
export class ContactStore {
  private readonly saved: Set<string>;
  private timer: NodeJS.Timeout | undefined;

  constructor(readonly file: string) {
    const list = readJson<unknown>(file, []);
    this.saved = new Set(Array.isArray(list) ? list.filter((item): item is string => typeof item === 'string') : []);
  }

  get size(): number { return this.saved.size; }

  has(phoneOrLid: string): boolean { return this.saved.has(phoneOrLid); }

  add(phoneOrLid: string): void {
    if (this.saved.has(phoneOrLid)) return;
    this.saved.add(phoneOrLid);
    // Agrupa as gravações: a sincronização inicial traz centenas de contatos de uma vez.
    clearTimeout(this.timer);
    this.timer = setTimeout(() => writeJson(this.file, [...this.saved].sort()), 1000);
  }
}
