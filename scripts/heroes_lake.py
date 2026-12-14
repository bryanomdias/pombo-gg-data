"""POMBO.GG — página Heróis calculada pelo data lake público (DuckDB), sem depender da API.

Gera data/heroes/patch.json, data/heroes/14.json e data/heroes/7.json. Cada arquivo traz, para
"all" (todos os elos) e para cada elo X ("X ou acima", média de elo da partida >= X), por herói:
vitórias, partidas, abates, mortes, assistências, banimentos e a vantagem média de almas da lane aos 15:00.
Só ranqueadas, modo normal.

Uso: pip install duckdb && python scripts/heroes_lake.py
"""
import datetime as dt, json, os, sys, time, urllib.request
import duckdb

LAKE = 'https://data.deadlock-api.com'
API = 'https://api.deadlock-api.com'
OUT = os.path.join(os.path.dirname(__file__), '..', 'data', 'heroes')
EVERY_H = float(os.environ.get('HEROES_EVERY_H', 3))
MAX_PATCH_DAYS = 45          # patch muito antigo: lê no máximo 45 dias
PATCH_GAP_DAYS = 5           # updates com menos de 5 dias de intervalo contam como um patch só
UA = 'pombo-gg-data/1.0 (+https://github.com/bryanomdias/pombo-gg-data)'

def log(*a): print(*a, flush=True)
def http_json(url):
  req = urllib.request.Request(url, headers={'User-Agent': UA, 'Accept': 'application/json'})
  return json.load(urllib.request.urlopen(req, timeout=120))
def iso(t): return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
def sql_ts(t): return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S')

# roda no máximo a cada EVERY_H horas (FORCE=1 ignora)
index_path = os.path.join(OUT, 'index.json')
if os.environ.get('FORCE') != '1' and os.path.exists(index_path):
  try:
    prev = json.load(open(index_path))
    age_h = (time.time() - dt.datetime.fromisoformat(prev['updated'].replace('Z', '+00:00')).timestamp()) / 3600
    if prev.get('source') == 'lake' and age_h < EVERY_H:
      log(f'Página Heróis: atualizada há {age_h:.1f} h; próxima em {EVERY_H - age_h:.1f} h.'); sys.exit(0)
  except Exception: pass

now = int(time.time()) // 3600 * 3600

# patch atual: início do último bloco de updates (notícias da Steam repassadas pela API)
def patch_start():
  dates = []
  try:
    feed = http_json(API + '/v2/patches')
    dates = [int(dt.datetime.fromisoformat(p['pub_date'].replace('Z', '+00:00')).timestamp())
             for p in feed if any(w in (p.get('title') or '').lower() for w in ('update', 'patch'))]
  except Exception as e: log('Patches (v2) indisponíveis:', e)
  if not dates:
    try: dates = [int(dt.datetime.fromisoformat(d.replace('Z', '+00:00')).timestamp()) for d in http_json(API + '/v1/patches/big-days')]
    except Exception as e: log('Patches (big-days) indisponíveis:', e)
  dates = sorted({d for d in dates if d < time.time()}, reverse=True)
  if not dates: return None
  start = dates[0]
  for d in dates[1:]:
    if start - d <= PATCH_GAP_DAYS * 86400: start = d
    else: break
  return start

p0 = patch_start()
if p0 is None: p0 = now - 14 * 86400; log('Sem lista de patches; "patch" = últimos 14 dias.')
p0 = max(p0, now - MAX_PATCH_DAYS * 86400)
windows = {'patch': p0, '14': now - 14 * 86400, '7': now - 7 * 86400}
scan_start = min(windows.values())
log(f'Página Heróis pelo data lake: patch desde {iso(p0)}; lendo desde {iso(scan_start)}')

manifest = http_json(LAKE + '/v1/manifest.json')
files = manifest['tables']['match_player']['files']
urls = []
for f in files:
  lo_st, hi_st = f.get('min_start_time'), f.get('max_start_time')
  if lo_st is not None and hi_st is not None:
    if hi_st >= scan_start: urls.append(LAKE + '/' + f['key'])
  elif (f.get('hi') or 0) >= scan_start: urls.append(LAKE + '/' + f['key'])
urls = [u for u in urls if all(ch.isalnum() or ch in ':/.-_' for ch in u)]
log(f'{len(urls)} arquivos')

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET threads = 8; SET http_retries = 6; SET http_timeout = 120000; SET preserve_insertion_order = false;")
try: con.execute(f"SET custom_user_agent = '{UA}'")
except Exception: pass

t0 = time.time()
flt = ', '.join(f"st >= {windows[k]} AS in_{k}" for k in windows)
con.execute(f"""
CREATE TEMP TABLE p AS
SELECT match_id, player_slot, epoch(start_time)::BIGINT AS st, coalesce(average_badge, 0) // 10 AS tier,
  hero_id AS hero, won::INTEGER AS won, kills, deaths, assists, team, assigned_lane AS lane, banned_hero_ids AS bans,
  "stats.net_worth"[list_position("stats.time_stamp_s", 900)] AS nw15, {flt}
FROM (
  SELECT match_id, player_slot, created_at, start_time, average_badge, hero_id, won, kills, deaths, assists, team,
    assigned_lane, banned_hero_ids, "stats.net_worth", "stats.time_stamp_s"
  FROM read_parquet([{','.join("'" + u + "'" for u in urls)}], union_by_name = true)
  WHERE start_time >= TIMESTAMP '{sql_ts(scan_start)}' AND start_time < TIMESTAMP '{sql_ts(now)}'
    AND CAST(match_mode AS VARCHAR) IN ('Ranked', '4') AND CAST(game_mode AS VARCHAR) IN ('Normal', '1')
  QUALIFY row_number() OVER (PARTITION BY match_id, player_slot ORDER BY created_at DESC) = 1
)
""")
rows_n, matches_n = con.execute("SELECT count(*), count(DISTINCT match_id) FROM p").fetchone()
log(f'{matches_n} partidas ranqueadas ({rows_n} jogadores) lidas em {round(time.time() - t0)} s')
if matches_n < 1000: log('Poucas partidas; nada publicado.'); sys.exit(1)

tiers = [r[0] for r in con.execute("SELECT DISTINCT tier FROM p WHERE tier >= 1 ORDER BY 1").fetchall()]
win_sum = lambda col, k: f"sum({col}) FILTER (WHERE in_{k})"

# heróis: por elo exato (soma acumulada vira "X ou acima" no Python)
hero_rows = con.execute("SELECT tier, hero, " + ', '.join(
  f"count(*) FILTER (WHERE in_{k}), {win_sum('won', k)}, {win_sum('kills', k)}, {win_sum('deaths', k)}, {win_sum('assists', k)}" for k in windows)
  + " FROM p GROUP BY ALL").fetchall()

# banimentos: uma linha por partida
ban_rows = con.execute("""
WITH m AS (SELECT match_id, any_value(tier) AS tier, any_value(bans) AS bans, """ + ', '.join(f"bool_or(in_{k}) AS in_{k}" for k in windows) + """
           FROM p GROUP BY match_id)
SELECT tier, NULL AS hero, """ + ', '.join(f"count(*) FILTER (WHERE in_{k} AND len(bans) > 0)" for k in windows) + """ FROM m GROUP BY tier
UNION ALL
SELECT tier, b AS hero, """ + ', '.join(f"count(*) FILTER (WHERE in_{k})" for k in windows) + """ FROM (SELECT tier, unnest(bans) AS b, """ + ', '.join(f"in_{k}" for k in windows) + """ FROM m) GROUP BY ALL
""").fetchall()

# lane aos 15:00: almas da dupla da lane menos as da dupla inimiga na mesma lane
lane_rows = con.execute("""
WITH l AS (SELECT match_id, lane, team, sum(nw15) AS s, count(nw15) AS c FROM p WHERE nw15 IS NOT NULL AND lane IS NOT NULL GROUP BY ALL),
d AS (SELECT p.tier, p.hero, a.s - b.s AS diff, """ + ', '.join(f"p.in_{k}" for k in windows) + """
      FROM p JOIN l a ON a.match_id = p.match_id AND a.lane = p.lane AND a.team = p.team
             JOIN l b ON b.match_id = p.match_id AND b.lane = p.lane AND b.team <> p.team
      WHERE a.c = b.c)
SELECT tier, hero, """ + ', '.join(f"count(*) FILTER (WHERE in_{k}), sum(diff) FILTER (WHERE in_{k})" for k in windows) + """ FROM d GROUP BY ALL
""").fetchall()
log(f'Agregado em {round(time.time() - t0)} s')

keys = ['all'] + [str(t) for t in tiers]
def acc():
  return {k: {} for k in keys}
os.makedirs(OUT, exist_ok=True)
updated = iso(time.time())
for wi, w in enumerate(windows):
  stats, bans, banm, lanes = acc(), acc(), {k: 0 for k in keys}, acc()
  def targets(tier):
    return ['all'] + [str(t) for t in tiers if tier >= t]
  for r in hero_rows:
    tier, hero = r[0], r[1]
    n, wins, k_, d_, a_ = (r[2 + wi * 5 + j] or 0 for j in range(5))
    if not n: continue
    for key in targets(tier):
      s = stats[key].setdefault(hero, [0, 0, 0, 0, 0])
      s[0] += wins; s[1] += n; s[2] += k_; s[3] += d_; s[4] += a_
  for r in ban_rows:
    tier, hero, c = r[0], r[1], r[2 + wi] or 0
    for key in targets(tier):
      if hero is None: banm[key] += c
      else: bans[key][hero] = bans[key].get(hero, 0) + c
  for r in lane_rows:
    tier, hero, n, s = r[0], r[1], r[2 + wi * 2] or 0, r[3 + wi * 2] or 0
    if not n: continue
    for key in targets(tier):
      e = lanes[key].setdefault(hero, [0, 0]); e[0] += s; e[1] += n
  out = {'updated': updated, 'period': w, 'start': iso(windows[w]), 'end': iso(now), 'source': 'lake', 'tiers': {}}
  for key in keys:
    rows = sum(v[1] for v in stats[key].values())
    if not rows: continue
    out['tiers'][key] = {
      'rows': rows,
      # [hero_id, vitórias, partidas, abates, mortes, assistências]
      'stats': [[h] + v for h, v in sorted(stats[key].items())],
      'ban_matches': banm[key],
      'bans': [[h, c] for h, c in sorted(bans[key].items())],
      # [hero_id, almas médias de vantagem da lane aos 15:00, partidas]
      'lanes': [[h, round(v[0] / v[1], 1), v[1]] for h, v in sorted(lanes[key].items()) if v[1]],
    }
  with open(os.path.join(OUT, w + '.json'), 'w') as fh: json.dump(out, fh, separators=(',', ':'))
  log(f"  {w}: {len(out['tiers'])} recortes, {out['tiers'].get('all', {}).get('rows', 0) // 12} partidas")
with open(index_path, 'w') as fh:
  json.dump({'updated': updated, 'source': 'lake', 'patch_start': iso(p0), 'periods': list(windows)}, fh)
log(f'Página Heróis publicada em {round(time.time() - t0)} s')
