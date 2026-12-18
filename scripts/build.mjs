// POMBO.GG — médias por herói × elo × duração, numa janela móvel de 30 dias.
// Cada dia vira um arquivo de histogramas (state/days/AAAA-MM-DD.json.gz) que dá para somar.
// A cada execução: baixa os dias que faltam (do mais recente para o mais antigo, dentro do tempo limite),
// apaga os dias fora da janela, soma tudo e publica data/bench-<elo>.json para o site.
// Uso: node scripts/build.mjs   (Node 20+, sem dependências)
import { mkdir, readFile, writeFile, readdir, unlink } from 'node:fs/promises';
import { gzipSync, gunzipSync } from 'node:zlib';

const API = 'https://api.deadlock-api.com/v1';
const WINDOW_DAYS = Number(process.env.WINDOW_DAYS ?? 30);   // janela móvel
const DAY_SAMPLE = Number(process.env.DAY_SAMPLE ?? Infinity); // partidas por dia: todas (ou um limite, ex.: DAY_SAMPLE=8000)
const SLICES = 8;                                           // fatias de 3 h por dia
const PARALLEL = Number(process.env.PARALLEL ?? 4);         // fatias baixadas ao mesmo tempo (a API aceita até 16 consultas simultâneas)
const BUDGET_MIN = Number(process.env.BUDGET_MIN ?? 75);    // tempo máximo baixando por execução
let LIMIT = Number(process.env.LIMIT ?? 200);
const MIN_SAMPLES = 20;
const STATE = new URL('../state/days/', import.meta.url);
const OUT = new URL('../data/', import.meta.url);
const started = Date.now();

// Faixas de duração: 0 = até 25 min, 1 = 25–35 min, 2 = mais de 35 min
const bucketOf = s => s < 1500 ? 0 : s < 2100 ? 1 : 2;
const METRICS = ['souls','neutros','caixas','dano','cura','obj','buffs','negadas','kda','aliados','mitigado','recebido'];
const RATIO = new Set(['kda']);
const read = {
  souls:   p => p.net_worth,
  neutros: p => last(p.stats_gold_neutral_creep),
  caixas:  p => last(p.stats_gold_treasure),
  dano:    p => last(p.stats_player_damage),
  cura:    p => sumOrNull(last(p.stats_player_healing), last(p.stats_player_barriering)),
  obj:     p => last(p.stats_boss_damage),
  buffs:   p => Array.isArray(p.power_up_buffs) ? p.power_up_buffs.filter(b => b.is_permanent).reduce((n,b) => n + (b.pickup_times_s?.length ?? b.value ?? 0),0) : null,
  negadas: p => last(p.stats_gold_denied),
  kda:     p => [p.kills,p.deaths,p.assists].every(Number.isFinite) ? (p.kills + p.assists) / Math.max(1,p.deaths) : null,
  aliados: p => sumOrNull(last(p.stats_teammate_healing), last(p.stats_teammate_barriering)),
  mitigado:p => sumOrNull(last(p.stats_damage_mitigated), last(p.stats_damage_absorbed)),
  recebido:p => last(p.stats_player_damage_taken)
};
const COLUMNS = 'hero_id,kills,deaths,assists,net_worth,power_up_buffs,stats.player_damage,stats.boss_damage,' +
  'stats.gold_neutral_creep,stats.gold_treasure,stats.gold_denied,stats.player_healing,stats.player_barriering,' +
  'stats.teammate_healing,stats.teammate_barriering,stats.damage_mitigated,stats.damage_absorbed,stats.player_damage_taken';

function last(series) { const v = Array.isArray(series) ? series.at(-1) : series; return Number.isFinite(v) ? v : null; }
function sumOrNull(a,b) { return a == null && b == null ? null : (a ?? 0) + (b ?? 0); }
const sleep = ms => new Promise(r => setTimeout(r,ms));
const outOfTime = () => (Date.now() - started) / 60000 > BUDGET_MIN;

// Histograma em escala log: cada faixa cobre ~3% de variação.
const BASE = Math.log(1.03);
const binOf = v => Math.max(0,Math.floor(Math.log(v + 1) / BASE));
const binLow = b => Math.exp(b * BASE) - 1;
const binHigh = b => Math.exp((b + 1) * BASE) - 1;

async function get(path, tries = 6) {
  for (let attempt = 1; ; attempt++) {
    let res;
    try { res = await fetch(API + path,{signal:AbortSignal.timeout(180000),headers:{'user-agent':'pombo-gg-data (daily build)'}}); }
    catch (error) { if (attempt >= tries) throw error; await sleep(10000 * attempt); continue; }
    if (res.ok) return res.json();
    if (attempt >= tries || (res.status < 500 && res.status !== 429)) throw new Error(`HTTP ${res.status}: ${(await res.text()).slice(0,200)}`);
    if (res.status === 504) { LIMIT = Math.max(50,Math.floor(LIMIT / 2)); path = path.replace(/limit=\d+/,'limit=' + LIMIT); }
    const wait = Math.min(60000,Number(res.headers.get('retry-after')) * 1000 || 10000 * attempt);
    console.log(`    ${res.status}, nova tentativa em ${Math.round(wait / 1000)}s`);
    await sleep(wait);
  }
}

// Baixa até `count` ranqueadas entre start e end (segundos), mais recentes primeiro.
async function fetchSlice(start,end,count) {
  const rows = [];
  let maxId = null;
  while (rows.length < count) {
    const params = new URLSearchParams({match_mode:'ranked',game_mode:'normal',min_unix_timestamp:String(start),max_unix_timestamp:String(end - 1),
      include_info:'true',extra_player_columns:COLUMNS,order_by:'match_id',order_direction:'desc',limit:String(Math.min(LIMIT,count - rows.length))});
    if (maxId) params.set('max_match_id',String(maxId - 1));
    const page = await get('/matches/metadata?' + params);
    if (!Array.isArray(page) || !page.length) break;
    rows.push(...page);
    maxId = Math.min(...page.map(r => r.match_id));
    if (page.length < Number(params.get('limit'))) break;
    await sleep(1200);
  }
  return rows;
}

// Um dia (UTC) vira: chave "elo|herói|faixa" -> {n, m: {métrica: [soma, quantidade, {faixa_do_histograma: contagem}]}}
function newDay() { return {matches:0,cells:{}}; }
function ingest(day,matches) {
  for (const match of matches) {
    const duration = Number(match.duration_s);
    if (!(duration >= 600)) continue;
    const badge = Number(match.average_badge ?? 0);
    const tier = Math.floor(badge / 10);
    if (!(tier >= 1)) continue;
    day.matches++;
    const minutes = duration / 60, bucket = bucketOf(duration);
    for (const p of match.players ?? []) {
      const hero = Number(p.hero_id);
      if (!hero) continue;
      const key = `${tier}|${hero}|${bucket}`;
      const cell = day.cells[key] ??= {n:0,m:{}};
      cell.n++;
      for (const metric of METRICS) {
        const raw = read[metric](p);
        if (!Number.isFinite(raw)) continue;
        const v = RATIO.has(metric) ? raw : raw / minutes;
        const h = cell.m[metric] ??= [0,0,{}];
        h[0] += v; h[1]++;
        const b = binOf(v);
        h[2][b] = (h[2][b] ?? 0) + 1;
      }
    }
  }
}
function roundDay(day) {
  for (const cell of Object.values(day.cells)) for (const h of Object.values(cell.m)) h[0] = Math.round(h[0] * 100) / 100;
  return day;
}

async function fetchDay(dayStart) {
  const day = newDay();
  const slice = 86400 / SLICES;
  const pending = Array.from({length:SLICES},(_,k) => SLICES - 1 - k);
  const t0 = Date.now();
  await Promise.all(Array.from({length:PARALLEL},async () => {
    while (pending.length) {
      const i = pending.shift();
      const rows = await fetchSlice(dayStart + i * slice,dayStart + (i + 1) * slice,Math.ceil(DAY_SAMPLE / SLICES));
      ingest(day,rows);
      console.log(`    ${new Date((dayStart + i * slice) * 1000).toISOString().slice(11,16)}–${new Date((dayStart + (i + 1) * slice) * 1000).toISOString().slice(11,16)} UTC: ${rows.length} partidas`);
    }
  }));
  console.log(`  dia baixado em ${Math.round((Date.now() - t0) / 60000)} min`);
  return roundDay(day);
}

// ---- janela de dias ----
const ymd = t => new Date(t * 1000).toISOString().slice(0,10);
const todayStart = Math.floor(Date.now() / 86400000) * 86400;
const wanted = Array.from({length:WINDOW_DAYS},(_,i) => todayStart - (i + 1) * 86400); // ontem, anteontem, …
await mkdir(STATE,{recursive:true});
await mkdir(OUT,{recursive:true});
const have = new Set((await readdir(STATE)).filter(f => f.endsWith('.json.gz')).map(f => f.slice(0,10)));
for (const name of have) if (!wanted.some(t => ymd(t) === name)) { await unlink(new URL(name + '.json.gz',STATE)); have.delete(name); console.log(`Removido (fora da janela): ${name}`); }

for (const t of wanted) {
  if (process.env.SKIP_FETCH) break; // dias já vieram do data lake (scripts/lake.py)
  const name = ymd(t);
  if (have.has(name)) continue;
  if (outOfTime()) { console.log(`Tempo da execução acabou; ${name} e anteriores ficam para a próxima.`); break; }
  console.log(`Baixando ${name}…`);
  try {
    const day = await fetchDay(t);
    if (day.matches < 100) { console.log(`  só ${day.matches} partidas, não salvo`); continue; }
    await writeFile(new URL(name + '.json.gz',STATE),gzipSync(JSON.stringify(day)));
    have.add(name);
    console.log(`  ${name}: ${day.matches} partidas salvas`);
  } catch (error) { console.log(`  falhou (${error.message}); tento de novo na próxima execução`); }
}

// ---- soma da janela ----
const total = {}; // "elo|herói|faixa" -> {n, m: {métrica: [soma, quantidade, Map]}}
let totalMatches = 0;
const tierMatches = {};
for (const name of [...have].sort()) {
  const day = JSON.parse(gunzipSync(await readFile(new URL(name + '.json.gz',STATE))));
  totalMatches += day.matches;
  for (const [key,cell] of Object.entries(day.cells)) {
    const [tier] = key.split('|');
    for (const k of [key,`all|${key.split('|')[1]}|${key.split('|')[2]}`]) {
      const t = total[k] ??= {n:0,m:{}};
      t.n += cell.n;
      for (const [metric,[sum,count,bins]] of Object.entries(cell.m)) {
        const h = t.m[metric] ??= [0,0,new Map()];
        h[0] += sum; h[1] += count;
        for (const [b,c] of Object.entries(bins)) h[2].set(Number(b),(h[2].get(Number(b)) ?? 0) + c);
      }
    }
    tierMatches[tier] = (tierMatches[tier] ?? 0) + cell.n;
  }
}

function quantiles(bins,count) {
  const sorted = [...bins.entries()].sort((a,b) => a[0] - b[0]);
  const out = [];
  for (let k = 0; k <= 20; k++) {
    const target = (k / 20) * (count - 1);
    let seen = 0, value = 0;
    for (const [b,c] of sorted) {
      if (target < seen + c) { const frac = c > 1 ? (target - seen) / (c - 1 || 1) : .5; value = binLow(b) + (binHigh(b) - binLow(b)) * Math.min(1,Math.max(0,frac)); break; }
      seen += c; value = binHigh(b);
    }
    out.push(round(value));
  }
  return out;
}
const round = x => Math.abs(x) >= 100 ? Math.round(x) : Math.round(x * 100) / 100;
function merge(cells) {
  const t = {n:0,m:{}};
  for (const cell of cells) {
    t.n += cell.n;
    for (const [metric,[sum,count,bins]] of Object.entries(cell.m)) {
      const h = t.m[metric] ??= [0,0,new Map()];
      h[0] += sum; h[1] += count;
      for (const [b,c] of bins) h[2].set(b,(h[2].get(b) ?? 0) + c);
    }
  }
  return t;
}
function publishCell(cell) {
  if (!cell || cell.n < MIN_SAMPLES) return null;
  const m = {};
  for (const [metric,[sum,count,bins]] of Object.entries(cell.m)) {
    if (count < MIN_SAMPLES) continue;
    m[metric] = {q:quantiles(bins,count),avg:round(sum / count)};
  }
  return {n:cell.n,m};
}
function heroesFor(tier) {
  const byHero = {};
  for (const [key,cell] of Object.entries(total)) {
    const [t,hero,bucket] = key.split('|');
    if (t !== String(tier)) continue;
    (byHero[hero] ??= {})[bucket] = cell;
  }
  const out = {};
  for (const [hero,buckets] of Object.entries(byHero)) {
    const entry = {};
    for (const b of ['0','1','2']) { const c = publishCell(buckets[b]); if (c) entry[b] = c; }
    const allCell = publishCell(merge(Object.values(buckets)));
    if (allCell) entry.all = allCell;
    if (Object.keys(entry).length) out[hero] = entry;
  }
  return out;
}

const ranks = (await get('/assets/ranks')).filter(r => Number.isInteger(r.tier) && r.tier >= 1 && r.name);
const updated = new Date().toISOString();
const days = [...have].sort();
const index = {updated,window_days:WINDOW_DAYS,days:days.length,first_day:days[0] ?? null,last_day:days.at(-1) ?? null,matches:totalMatches,
  buckets:{0:'até 25 min',1:'25–35 min',2:'mais de 35 min'},tiers:{}};
for (const rank of ranks.sort((a,b) => a.tier - b.tier)) {
  const heroes = heroesFor(rank.tier);
  const file = new URL(`bench-${rank.tier}.json`,OUT);
  if (Object.keys(heroes).length) await writeFile(file,JSON.stringify({updated,tier:rank.tier,name:rank.name,days:days.length,heroes}));
  else await unlink(file).catch(() => {});
  index.tiers[rank.tier] = {name:rank.name,player_games:tierMatches[rank.tier] ?? 0,heroes:Object.keys(heroes).length};
  console.log(`${rank.name}: ${tierMatches[rank.tier] ?? 0} jogadores × partida, ${Object.keys(heroes).length} heróis`);
}
await writeFile(new URL('bench-all.json',OUT),JSON.stringify({updated,tier:0,name:'Todos os elos',days:days.length,heroes:heroesFor('all')}));
await writeFile(new URL('index.json',OUT),JSON.stringify(index,null,1));
console.log(`Janela: ${days.length}/${WINDOW_DAYS} dias (${index.first_day} a ${index.last_day}), ${totalMatches} partidas.`);
if (days.length < WINDOW_DAYS) console.log('Ainda faltam dias: rode de novo (Run workflow) até completar os 30.');
if (!days.length) process.exit(1);
