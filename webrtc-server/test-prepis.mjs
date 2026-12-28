// Test skladania dialogu z prepisu (bez siete): repliky podla casov slov,
// interpunkcia z viet, vymyslene vety a zoradenie dvoch stop.
import { naRepliky, zlozDialog } from "./zapisovatel/spracovanie.js";

let pass = 0, fail = 0;
function check(label, got, want) {
  const ok = JSON.stringify(got) === JSON.stringify(want);
  if (ok) { pass++; console.log(`  ✅ ${label}`); }
  else { fail++; console.log(`  ❌ ${label}\n     je:   ${JSON.stringify(got)}\n     malo: ${JSON.stringify(want)}`); }
}

// Dva useky reci (5-7 s a 20-22 s) su v nahravke pre prepis zlepene na 0-2 a 2-4 s.
const chunk = { parts: [{ a: 5, b: 7, cStart: 0 }, { a: 20, b: 22, cStart: 2 }], length: 4 };
const slova = (...w) => w.map(([word, start, end]) => ({ word, start, end }));

check("veta cez dva useky sa rozdeli a ma interpunkciu", naRepliky(chunk, {
  segments: [{ start: 0, end: 4, text: " Dobrý deň, pošlite faktúru. Ďakujem, dovidenia." }],
  words: slova(["Dobrý", 0, .4], ["deň", .4, .8], ["pošlite", .9, 1.4], ["faktúru", 1.4, 1.9], ["Ďakujem", 2.2, 2.8], ["dovidenia", 2.9, 3.6])
}), [{ t: 5, text: "Dobrý deň, pošlite faktúru." }, { t: 20, text: "Ďakujem, dovidenia." }]);

check("bez casov slov ostane delenie po vetach", naRepliky(chunk, {
  segments: [{ start: 0, end: 2, text: " Prvá veta." }, { start: 2, end: 4, text: " Druhá veta." }]
}), [{ t: 5, text: "Prvá veta." }, { t: 20, text: "Druhá veta." }]);

check("vymyslena veta sa vynecha aj so slovami", naRepliky(chunk, {
  segments: [{ start: 0, end: 2, text: " Pošlite to." }, { start: 2, end: 4, text: " Ďakujem za pozornosť." }],
  words: slova(["Pošlite", 0, 1], ["to", 1, 1.5], ["Ďakujem", 2.1, 2.6], ["za", 2.6, 2.8], ["pozornosť", 2.8, 3.5])
}), [{ t: 5, text: "Pošlite to." }]);

check("slovo, ktore vo vete nie je, sa nestrati", naRepliky(chunk, {
  segments: [{ start: 0, end: 2, text: " Úrok je 3,8%." }],
  words: slova(["Úrok", 0, .5], ["je", .5, .7], ["tri", .8, 1.2], ["3,8%", 1.2, 1.8])
}), [{ t: 5, text: "Úrok je tri 3,8%." }]);

check("dialog je podla casu a susedne repliky su spojene", zlozDialog([
  { t: 1, name: "A", text: "Dobrý deň." }, { t: 9, name: "A", text: "Áno." }, { t: 11, name: "A", text: "Pošlem." },
  { t: 4, name: "B", text: "Pošlete faktúru?" }
]), [{ t: 1, name: "A", text: "Dobrý deň." }, { t: 4, name: "B", text: "Pošlete faktúru?" }, { t: 9, name: "A", text: "Áno. Pošlem." }]);

console.log(`\n${pass} OK, ${fail} zlyhalo`);
process.exit(fail ? 1 : 0);
