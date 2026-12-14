// POMBO.GG — pré-cálculo diário das médias por herói × elo × duração.
// Baixa ranqueadas recentes da Deadlock API e salva a distribuição (21 quantis + média) de cada métrica.
// Uso: node scripts/build.mjs   (Node 20+, sem dependências)
import { mkdir, writeFile } from 'node:fs/promises';

const API = 'https://api.deadlock-api.com/v1';
const DAYS = Number(process.env.DAYS ?? 14);          // janela máxima de partidas
const TOTAL = Number(process.env.TOTAL ?? 9000);      // quantas ranqueadas recentes baixar (todos os elos)
let LIMIT = Number(process.env.LIMIT ?? 200);         // partidas por página (diminui sozinho se a API demorar)
const MIN_SAMPLES = 20;                               // mínimo de partidas para publicar um herói/faixa
const OUT = new URL('../data/', import.meta.url);

// Faixas de duração: 0 = até 25 min, 1 = 25–35 min, 2 = mais de 35 min
const bucketOf = s => s < 1500 ? '0' : s < 2100 ? '1' : '2';
// Métricas: valor por minuto (contagens) ou proporção (kda)
const METRICS = {
  souls:   p => p.net_worth,
  neutros: p => last(p.stats_gold_neutral_creep),
  caixas:  p => last(p.stats_gold_treasure),
  dano:    p => last(p.stats_player_damage),
  cura:    p => sumOrNull(last(p.stats_player_healing), last(p.stats_player_barriering)),
  obj:     p => last(p.stats_boss_damage),
  buffs:   p => Array.isArray(p.power_up_buffs) ? p.power_up_buffs.filter(b => b.is_permanent).reduce((n,b) => n + (b.pickup_times_s?.length ?? b.value ?? 0),0) : null,
  negadas: p => last(p.stats_gold_denied),
  kda:     p => [p.kills,p.deaths,p.assists].every(Number.isFinite) ? (p.kills + p.assists) / Math.max(1,p.deaths) : null
};
const RATIO = new Set(['kda']);
const COLUMNS = 'hero_id,kills,deaths,assists,net_worth,power_up_buffs,stats.player_damage,stats.boss_damage,' +
  'stats.gold_neutral_creep,stats.gold_treasure,stats.gold_denied,stats.player_healing,stats.player_barriering';

function last(series) { const v = Array.isArray(series) ? series.at(-1) : series; return Number.isFinite(v) ? v : null; }
function sumOrNull(a,b) { return a == null && b == null ? null : (a ?? 0) + (b ?? 0); }
const sleep = ms => new Promise(r => setTimeout(r,ms));

async function get(path, tries = 6) {
  for (let attempt = 1; ; attempt++) {
    let res;
    try { res = await fetch(API + path,{signal:AbortSignal.timeout(180000),headers:{'user-agent':'pombo-gg-data (daily build)'}}); }
    catch (error) { if (attempt >= tries) throw error; await sleep(10000 * attempt); continue; }
    if (res.ok) return res.json();
    if (attempt >= tries || (res.status < 500 && res.status !== 429)) throw new Error(`HTTP ${res.status} em ${path.slice(0,120)}: ${(await res.text()).slice(0,200)}`);
    if (res.status === 504) {
      // a consulta demorou demais: tenta de novo pedindo menos partidas por vez
      LIMIT = Math.max(50,Math.floor(LIMIT / 2));
      path = path.replace(/limit=\d+/,'limit=' + LIMIT);
    }
    const wait = Math.min(60000,Number(res.headers.get('retry-after')) * 1000 || 10000 * attempt);
    console.log(`  ${res.status}, nova tentativa em ${Math.round(wait/1000)}s`);
    await sleep(wait);
  }
}

function quantiles(values) {
  const v = values.slice().sort((a,b) => a - b), n = v.length;
  const q = p => { const i = p * (n - 1), lo = Math.floor(i), hi = Math.ceil(i); return v[lo] + (v[hi] - v[lo]) * (i - lo); };
  return Array.from({length:21},(_,k) => round(q(k / 20)));
}
const round = x => Math.abs(x) >= 100 ? Math.round(x) : Math.round(x * 100) / 100;

// rows: heroId -> bucket -> metric -> number[]
function emptyStore() { return new Map(); }
function add(store,heroId,bucket,metric,value) {
  if (!store.has(heroId)) store.set(heroId,new Map());
  const hero = store.get(heroId);
  for (const b of [bucket,'all']) {
    if (!hero.has(b)) hero.set(b,{n:0,m:{}});
    const cell = hero.get(b);
    (cell.m[metric] ??= []).push(value);
  }
}
function countGame(store,heroId,bucket) {
  for (const b of [bucket,'all']) store.get(heroId).get(b).n++;
}
function summarize(store) {
  const heroes = {};
  for (const [heroId,buckets] of store) {
    const out = {};
    for (const [b,cell] of buckets) {
      if (cell.n < MIN_SAMPLES) continue;
      const m = {};
      for (const [metric,values] of Object.entries(cell.m)) {
        if (values.length < MIN_SAMPLES) continue;
        m[metric] = {q:quantiles(values),avg:round(values.reduce((a,x) => a + x,0) / values.length)};
      }
      out[b] = {n:cell.n,m};
    }
    if (Object.keys(out).length) heroes[heroId] = out;
  }
  return heroes;
}

async function fetchRecent() {
  const since = Math.floor(Date.now() / 1000) - DAYS * 86400;
  const matches = [];
  let maxId = null;
  while (matches.length < TOTAL) {
    const params = new URLSearchParams({match_mode:'ranked',game_mode:'normal',min_unix_timestamp:String(since),
      include_info:'true',extra_player_columns:COLUMNS,order_by:'match_id',order_direction:'desc',limit:String(LIMIT)});
    if (maxId) params.set('max_match_id',String(maxId - 1));
    let rows;
    try { rows = await get('/matches/metadata?' + params); }
    catch (error) { console.log('  parou: ' + error.message); break; }
    if (!Array.isArray(rows) || !rows.length) break;
    matches.push(...rows);
    maxId = Math.min(...rows.map(r => r.match_id));
    console.log(`  ${matches.length} partidas (página de ${rows.length})`);
    await sleep(1500);
  }
  return matches;
}

function ingest(store,matches) {
  let games = 0;
  for (const match of matches) {
    const duration = Number(match.duration_s);
    if (!(duration >= 600)) continue; // ignora partidas encerradas cedo
    const minutes = duration / 60, bucket = bucketOf(duration);
    for (const p of match.players ?? []) {
      const heroId = Number(p.hero_id);
      if (!heroId) continue;
      let any = false;
      for (const [metric,get] of Object.entries(METRICS)) {
        const v = get(p);
        if (!Number.isFinite(v)) continue;
        add(store,heroId,bucket,metric,RATIO.has(metric) ? v : v / minutes);
        any = true;
      }
      if (any) { countGame(store,heroId,bucket); games++; }
    }
  }
  return games;
}

const ranks = (await get('/assets/ranks')).filter(r => Number.isInteger(r.tier) && r.tier >= 1 && r.name);
await mkdir(OUT,{recursive:true});
console.log('Baixando ranqueadas recentes de todos os elos…');
const recent = await fetchRecent();
const byTier = new Map();
for (const match of recent) {
  const badge = Number(match.average_badge ?? Math.round(((match.average_badge_team0 || 0) + (match.average_badge_team1 || 0)) / 2));
  const tier = Math.floor(badge / 10);
  if (!(tier >= 1)) continue;
  if (!byTier.has(tier)) byTier.set(tier,[]);
  byTier.get(tier).push(match);
}
const all = emptyStore();
const index = {updated:new Date().toISOString(),matches:recent.length,buckets:{0:'até 25 min',1:'25–35 min',2:'mais de 35 min'},tiers:{}};
ingest(all,recent);
for (const rank of ranks.sort((a,b) => a.tier - b.tier)) {
  const matches = byTier.get(rank.tier) ?? [];
  const store = emptyStore();
  const games = ingest(store,matches);
  const heroes = summarize(store);
  if (Object.keys(heroes).length) await writeFile(new URL(`bench-${rank.tier}.json`,OUT),JSON.stringify({updated:index.updated,tier:rank.tier,name:rank.name,matches:matches.length,heroes}));
  index.tiers[rank.tier] = {name:rank.name,matches:matches.length,games,heroes:Object.keys(heroes).length};
  console.log(`${rank.name}: ${matches.length} partidas, ${Object.keys(heroes).length} heróis`);
}
await writeFile(new URL('bench-all.json',OUT),JSON.stringify({updated:index.updated,tier:0,name:'Todos os elos',matches:recent.length,heroes:summarize(all)}));
await writeFile(new URL('index.json',OUT),JSON.stringify(index,null,1));
console.log('Pronto: ' + recent.length + ' partidas.');
if (recent.length < 500) process.exit(1);
