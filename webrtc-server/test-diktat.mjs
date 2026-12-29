// Test prijmu nadiktovanej poznamky (POST /diktat) s napodobenym Frappe.
import http from "node:http";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname } from "node:path";
import { cistyPrepis } from "./zapisovatel/diktat.js";

const PORT = 18121, FRAPPE_PORT = 18122;
let pass = 0, fail = 0;
function check(label, ok, info) {
  if (ok) { pass++; console.log(`  ✅ ${label}`); }
  else { fail++; console.log(`  ❌ ${label} ${JSON.stringify(info)}`); }
}

const ulozene = new Map();
let vypadok = false;
const frappe = http.createServer(async (req, res) => {
  let telo = "";
  for await (const c of req) telo += c;
  const odpoved = (status, body) => { res.writeHead(status, { "Content-Type": "application/json" }); res.end(JSON.stringify(body)); };
  if (vypadok) return odpoved(502, {});
  if (req.url.endsWith("bcservices.api.me.me")) {
    const t = req.headers["x-clerk-authorization"];
    if (t === "Bearer poradca") return odpoved(200, { message: { success: true, advisor: { email: "p@x.sk" } } });
    if (t === "Bearer klient") return odpoved(200, { message: { success: true, client: { email: "k@x.sk" } } });
    return odpoved(200, { message: { success: false, message: "Invalid token" } });
  }
  const d = JSON.parse(telo);
  if (req.headers.authorization !== "token k:s") return odpoved(403, {});
  if (d.hovor !== "CALL-1") return odpoved(417, { _server_messages: JSON.stringify([JSON.stringify({ message: "Hovor neexistuje." })]) });
  const uz = ulozene.has(d.kluc);
  if (!uz) ulozene.set(d.kluc, d);
  odpoved(200, { message: { id: "DIKTAT-1", uz_existuje: uz } });
}).listen(FRAPPE_PORT);

const server = spawn("node", ["server.js"], {
  cwd: dirname(fileURLToPath(import.meta.url)),
  env: { ...process.env, PORT: String(PORT), AI_ZAPISOVATEL: "off", FRAPPE_URL: `http://127.0.0.1:${FRAPPE_PORT}`, FRAPPE_API_KEY: "k", FRAPPE_API_SECRET: "s" }
});
await new Promise(r => server.stdout.on("data", d => String(d).includes("running") && r()));

const KLUC = "0f8fad5b-d9cb-469f-a165-70867728950e";
async function posli({ token = "poradca", hovor = "CALL-1", kluc = KLUC, telo = Buffer.from("zvuk") } = {}) {
  const res = await fetch(`http://127.0.0.1:${PORT}/diktat?hovor=${hovor}&kluc=${kluc}&sekundy=7.4`, {
    method: "POST", headers: token ? { Authorization: `Bearer ${token}` } : {}, body: telo
  });
  return { status: res.status, ...(await res.json()) };
}

try {
  let r = await posli();
  check("poradca ulozi poznamku", r.status === 200 && r.id === "DIKTAT-1", r);
  const u = ulozene.get(KLUC);
  check("do Frappe ide zvuk, e-mail z tokenu a dlzka", u?.email === "p@x.sk" && u.sekundy === 7 && Buffer.from(u.nahravka, "base64").toString() === "zvuk", u);
  r = await posli();
  check("opakovane poslanie nic nezdvoji", r.status === 200 && ulozene.size === 1, r);
  r = await posli({ token: "" });
  check("bez tokenu 401, appka skusi znova", r.status === 401 && !r.trvale, r);
  r = await posli({ token: "zly" });
  check("neplatny token 401", r.status === 401 && !r.trvale, r);
  r = await posli({ token: "klient" });
  check("klient diktovat nemoze", r.status === 403 && r.trvale, r);
  r = await posli({ hovor: "CALL-2" });
  check("cudzi hovor sa odmietne natrvalo aj s dovodom", r.status === 422 && r.trvale && r.chyba === "Hovor neexistuje.", r);
  r = await posli({ telo: Buffer.alloc(0) });
  check("prazdna nahravka", r.status === 400 && r.trvale, r);
  r = await posli({ kluc: "x" });
  check("bez kluca", r.status === 400, r);
  r = await posli({ telo: Buffer.alloc(13 * 1024 * 1024) }).catch(() => ({ status: 413, trvale: true }));
  check("prilis velka nahravka", r.status === 413 && r.trvale, r);
  vypadok = true;
  r = await posli();
  check("vypadok Frappe: appka si nahravku necha", r.status === 502 && !r.trvale, r);
  const zdravie = await fetch(`http://127.0.0.1:${PORT}/health`);
  check("server bezi dalej", zdravie.ok);
  check("vymyslena veta z ticha sa vynecha", cistyPrepis({ segments: [{ text: " Pošlem ponuku." }, { text: " Ďakujem za pozornosť." }] }) === "Pošlem ponuku.");
  check("len vymyslena veta = bez reci", cistyPrepis({ segments: [{ text: " Titulky vytvoril JohnyX." }] }) === "");
} finally {
  server.kill();
  frappe.close();
}
console.log(`\n${pass} OK, ${fail} zlyhalo`);
process.exit(fail ? 1 : 0);
