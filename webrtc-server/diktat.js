// Poznamka, ktoru poradca nadiktuje v appke hned po hovore:
//   POST /diktat?hovor=<callId>&kluc=<uuid>&sekundy=<n>
//   Authorization: Bearer <JWT z appky>, telo = zvuk (m4a)
//
// Tu sa poznamka len overi a ulozi do Frappe, aby sa nahravka nestratila a appka
// dostala odpoved hned. Prepis a ulohy robi proces zapisovatela (zapisovatel/diktat.js).
// Appka posiela znova, kym nedostane 200; vdaka "kluc" sa nic nezdvoji.

const MAX_BYTES = 12 * 1024 * 1024;    // 10 minut zvuku z appky ma okolo 4 MB

const frappe = (metoda) => `${process.env.FRAPPE_URL.replace(/\/$/, "")}/api/method/${metoda}`;

/** Chyba s HTTP stavom pre appku. trvale = opakovat to nema zmysel. */
class ChybaDiktatu extends Error {
  constructor(status, message, trvale = false) {
    super(message);
    this.status = status;
    this.trvale = trvale;
  }
}

async function volaj(url, init) {
  try {
    return await fetch(url, { ...init, signal: AbortSignal.timeout(60000) });
  } catch {
    throw new ChybaDiktatu(502, "Frappe neodpoveda.");
  }
}

/** E-mail poradcu podla tokenu z appky. Overi ho Frappe, ktore token vydalo. */
async function overPoradcu(auth) {
  const jwt = /^Bearer\s+(\S+)$/i.exec(auth || "")?.[1];
  if (!jwt) throw new ChybaDiktatu(401, "Chyba prihlasenie.");
  // Frappe by hlavicku Authorization povazovalo za vlastny OAuth token.
  const res = await volaj(frappe("bcservices.api.me.me"), { headers: { "X-Clerk-Authorization": `Bearer ${jwt}` } });
  const body = await res.json().catch(() => ({}));
  if (res.ok && body.message?.advisor?.email) return body.message.advisor.email;
  if (res.ok && body.message?.client) throw new ChybaDiktatu(403, "Diktovať môže len poradca.", true);
  // Neplatny token vrati me.me ako 200 so success: false.
  if (body.message?.success === false || res.status === 401 || res.status === 403) throw new ChybaDiktatu(401, "Prihlasenie neplati.");
  throw new ChybaDiktatu(502, `Overenie zlyhalo (${res.status}).`);
}

async function nacitajTelo(req) {
  const chunks = [];
  let velkost = 0;
  for await (const c of req) {
    velkost += c.length;
    if (velkost > MAX_BYTES) throw new ChybaDiktatu(413, "Nahrávka je príliš dlhá.", true);
    chunks.push(c);
  }
  return Buffer.concat(chunks);
}

function spravaZFrappe(body) {
  try {
    return JSON.parse(JSON.parse(body._server_messages)[0]).message;
  } catch {
    return null;
  }
}

async function ulozDoFrappe(udaje) {
  const res = await volaj(frappe("web_diktat"), {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `token ${process.env.FRAPPE_API_KEY}:${process.env.FRAPPE_API_SECRET}`
    },
    body: JSON.stringify({ akcia: "uloz", ...udaje })
  });
  const body = await res.json().catch(() => ({}));
  if (res.ok && body.message?.id) return body.message;
  // Hovor neexistuje, poradca v nom nebol a pod.: znova by to dopadlo rovnako.
  const sprava = spravaZFrappe(body);
  if ([403, 404, 417].includes(res.status) && sprava) throw new ChybaDiktatu(422, sprava, true);
  throw new ChybaDiktatu(502, `Ulozenie zlyhalo (${res.status}).`);
}

/** Obsluzi poziadavku. Vrati { status, telo, log } a pri uspechu aj id poznamky. */
export async function prijmiDiktat(req) {
  const q = new URL(req.url, "http://localhost").searchParams;
  const hovor = q.get("hovor") || "";
  try {
    if (!process.env.FRAPPE_URL || !process.env.FRAPPE_API_KEY || !process.env.FRAPPE_API_SECRET) {
      throw new ChybaDiktatu(503, "Diktovanie nie je zapnute.");
    }
    const kluc = q.get("kluc") || "";
    if (!hovor || !/^[\w-]{16,80}$/.test(kluc)) throw new ChybaDiktatu(400, "Neúplná požiadavka.", true);
    if (Number(req.headers["content-length"]) > MAX_BYTES) throw new ChybaDiktatu(413, "Nahrávka je príliš dlhá.", true);

    const email = await overPoradcu(req.headers.authorization);
    const zvuk = await nacitajTelo(req);
    if (!zvuk.length) throw new ChybaDiktatu(400, "Nahrávka je prázdna.", true);
    const sekundy = Math.min(3600, Math.max(0, Math.round(Number(q.get("sekundy")) || 0)));
    const u = await ulozDoFrappe({ kluc, hovor, email, sekundy, nahravka: zvuk.toString("base64") });
    return {
      status: 200,
      telo: { ok: true, id: u.id },
      id: u.uz_existuje ? null : u.id,
      log: { call: hovor, diktat: u.id, dlzka: `${sekundy}s`, kB: Math.round(zvuk.length / 1024), znova: u.uz_existuje ? "ano" : undefined }
    };
  } catch (e) {
    const status = e instanceof ChybaDiktatu ? e.status : 500;
    return {
      status,
      telo: { ok: false, chyba: e instanceof ChybaDiktatu ? e.message : "Chyba servera.", trvale: Boolean(e.trvale) },
      id: null,
      log: { call: hovor, status, chyba: e.message }
    };
  }
}
