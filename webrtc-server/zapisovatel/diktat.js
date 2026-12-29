// Spracovanie poznamky, ktoru poradca nadiktoval po hovore (ulozil ju ../diktat.js):
//   1. stiahne nahravku z Frappe
//   2. prepise ju cez Groq a prepis ulozi do Frappe
//   3. posle ju do n8n rovnako ako zhrnutie hovoru, len s ID poznamky (DIKTAT-...);
//      Frappe podla neho spozna, kto a pri ktorom klientovi diktoval, a zapise ulohy
// Nahravka ostava vo Frappe, tu sa docasny subor vzdy zmaze.
// Kazdy krok sa da zopakovat: co je uz hotove, sa preskoci.

import fs from "node:fs";
import path from "node:path";
import { logInfo, logOk, logErr } from "./log.js";
import { posliDoN8n } from "./n8n.js";
import { frameLevels, isHallucination, transcribe } from "./spracovanie.js";

const TICHO_DB = -48;                  // hlasnejsich 5 % nahravky pod touto hranicou = nikto nehovoril

async function frappe(akcia, udaje = {}) {
  const res = await fetch(`${process.env.FRAPPE_URL.replace(/\/$/, "")}/api/method/web_diktat`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `token ${process.env.FRAPPE_API_KEY}:${process.env.FRAPPE_API_SECRET}`
    },
    body: JSON.stringify({ akcia, ...udaje }),
    signal: AbortSignal.timeout(60000)
  });
  if (!res.ok) throw new Error(`Frappe ${akcia} HTTP ${res.status}`);
  return res;
}
const frappeJson = async (akcia, udaje) => (await (await frappe(akcia, udaje)).json()).message;

export const diktovanieZapnute = () => Boolean(process.env.FRAPPE_URL && process.env.FRAPPE_API_KEY && process.env.FRAPPE_API_SECRET);

/** Poznamky, ktore ostali nedokoncene (restart servera, vypadok Groq alebo n8n). */
export const cakajuceDiktaty = () => frappeJson("cakajuce");

/** Text z odpovede Whispera bez viet, ktore si v tichu vymyslel. */
export const cistyPrepis = ({ segments = [] }) =>
  segments.filter(s => !isHallucination(s.text)).map(s => s.text.trim()).join(" ").trim();

async function prepis(id, dir) {
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, "diktat.m4a");
  fs.writeFileSync(file, Buffer.from(await (await frappe("nahravka", { id })).arrayBuffer()));
  // Na rozdiel od hovoru sa ticho nevystrihuje: v diktovani je reci vacsina a prah
  // odvodeny od sumu pozadia by odrezal tichsie slova.
  const levels = (await frameLevels(file)).sort((a, b) => a - b);
  if (!levels.length || levels[Math.floor(levels.length * 0.95)] < TICHO_DB) return "";
  return cistyPrepis(await transcribe(file));
}

export async function spracujDiktat({ callId: id, dir }) {
  const started = Date.now();
  try {
    const d = await frappeJson("udaje", { id });
    if (d.spracovany || d.stav === "Bez reči") return;
    let text = d.stav === "Hotové" ? d.prepis : "";
    if (!text) {
      text = await prepis(id, dir);
      await frappe("prepis", { id, stav: text ? "Hotové" : "Bez reči", prepis: text });
      logInfo("DIKTAT-PREPIS", { diktat: id, slova: text ? text.split(/\s+/).length : 0 });
    }
    if (text) await posliDoN8n(id, text, [{ meno: d.meno, email: d.email }]);
    logOk("DIKTAT-SPRACOVANY", { diktat: id, trvalo: `${Math.round((Date.now() - started) / 1000)}s` });
  } catch (e) {
    logErr("DIKTAT-ZLYHAL", { diktat: id, chyba: e.message });
    await frappe("prepis", { id, stav: "Chyba" }).catch(() => {});
  }
}
