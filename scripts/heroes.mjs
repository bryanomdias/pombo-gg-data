// POMBO.GG — pré-cálculo da página Heróis (tier list): para cada elo × período (7/14/30 dias),
// salva as respostas de hero-stats, hero-ban-stats e lane-matchup-stats em data/heroes/<elo>-<dias>.json.
// Roda no máximo a cada HEROES_EVERY_H horas (padrão 6). Uso: node scripts/heroes.mjs
import { mkdir, readFile, writeFile } from 'node:fs/promises';

const API = 'https://api.deadlock-api.com/v1';
const EVERY_H = Number(process.env.HEROES_EVERY_H ?? 6);
const BUDGET_MIN = Number(process.env.HEROES_BUDGET_MIN ?? 35);
const PERIODS = [30,14,7];
const PARALLEL = 2;                      // combinações ao mesmo tempo (3 consultas cada)
const OUT = new URL('../data/heroes/', import.meta.url);
const started = Date.now();
const sleep = ms => new Promise(r => setTimeout(r,ms));
const outOfTime = () => (Date.now() - started) / 60000 > BUDGET_MIN;

async function get(path, tries = 5) {
  for (let attempt = 1; ; attempt++) {
    let res;
    try { res = await fetch(API + path,{signal:AbortSignal.timeout(120000),headers:{'user-agent':'pombo-gg-data (heroes build)'}}); }
    catch (error) { if (attempt >= tries) throw error; await sleep(15000 * attempt); continue; }
    if (res.ok) return res.json();
    if (attempt >= tries || (res.status < 500 && res.status !== 429)) throw new Error(`HTTP ${res.status}`);
    // 504: a API pode terminar o cálculo e guardar em cache; tentar de novo depois costuma funcionar
    await sleep(Math.min(90000,Number(res.headers.get('retry-after')) * 1000 || 20000 * attempt));
  }
}

await mkdir(OUT,{recursive:true});
let index = {};
try { index = JSON.parse(await readFile(new URL('index.json',OUT),'utf8')); } catch {}
if (index.updated && (Date.now() - Date.parse(index.updated)) / 3600000 < EVERY_H && !process.env.FORCE) {
  console.log(`Página Heróis atualizada há menos de ${EVERY_H} h (${index.updated}); pulando.`);
  process.exit(0);
}

const ranks = (await get('/assets/ranks')).filter(r => Number.isInteger(r.tier) && r.tier >= 1 && r.name);
const tiers = [{key:'all',name:'Todos os elos'}];
for (const rank of ranks.sort((a,b) => a.tier - b.tier)) {
  const divisions = Object.keys(rank.images ?? {}).map(k => /^subrank(\d+)$/.exec(k)).filter(Boolean).map(m => Number(m[1]));
  if (divisions.length) tiers.push({key:String(rank.tier),name:rank.name,min:rank.tier * 10 + Math.min(...divisions),max:rank.tier * 10 + Math.max(...divisions)});
}
// ordem: o que o site mostra primeiro (todos os elos, 30 dias) vem antes
const jobs = [];
for (const days of PERIODS) for (const tier of tiers) jobs.push({tier,days});

const end = Math.floor(Date.now() / 3600000) * 3600;
const results = {...(index.files ?? {})};
async function run(job) {
  const {tier,days} = job;
  const params = new URLSearchParams({game_mode:'normal',match_mode:'ranked',min_unix_timestamp:String(end - days * 86400),max_unix_timestamp:String(end)});
  if (tier.min != null) { params.set('min_average_badge',String(tier.min)); params.set('max_average_badge',String(tier.max)); }
  const lane = new URLSearchParams(params);
  for (const [k,v] of Object.entries({sample_time_s:900,group_by:'hero_ids',min_matches:1})) lane.set(k,String(v));
  const [stats,bans,lanes] = await Promise.allSettled([get('/analytics/hero-stats?' + params),get('/analytics/hero-ban-stats?' + params),get('/analytics/lane-matchup-stats?' + lane)]);
  const name = `${tier.key}-${days}`;
  if (stats.status !== 'fulfilled' || !Array.isArray(stats.value)) { console.log(`  ${tier.name} · ${days} dias: falhou (${stats.reason?.message ?? 'resposta inválida'})`); return; }
  await writeFile(new URL(name + '.json',OUT),JSON.stringify({updated:new Date().toISOString(),tier:tier.key,days,start:end - days * 86400,end,
    stats:stats.value,bans:bans.status === 'fulfilled' ? bans.value : null,lanes:lanes.status === 'fulfilled' ? lanes.value : null}));
  results[name] = {updated:new Date().toISOString(),bans:bans.status === 'fulfilled',lanes:lanes.status === 'fulfilled'};
  console.log(`  ${tier.name} · ${days} dias: ok${bans.status === 'fulfilled' ? '' : ' (sem bans)'}${lanes.status === 'fulfilled' ? '' : ' (sem lane)'}`);
}
console.log(`Página Heróis: ${jobs.length} combinações`);
const queue = jobs.slice();
await Promise.all(Array.from({length:PARALLEL},async () => {
  while (queue.length && !outOfTime()) await run(queue.shift());
}));
if (queue.length) console.log(`Tempo esgotado; ${queue.length} combinações ficam para a próxima.`);
await writeFile(new URL('index.json',OUT),JSON.stringify({updated:queue.length ? index.updated ?? null : new Date().toISOString(),files:results},null,1));
