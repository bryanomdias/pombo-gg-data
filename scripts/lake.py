"""POMBO.GG — lê o data lake público da Deadlock API (arquivos Parquet) com DuckDB e grava,
para cada dia que falta na janela de 30 dias, os histogramas por elo × herói × duração × métrica
em state/days/AAAA-MM-DD.json.gz (mesmo formato que scripts/build.mjs soma e publica).
Não consulta o banco da API: só baixa partes dos arquivos públicos.
Uso: pip install duckdb && python scripts/lake.py
"""
import datetime as dt, gzip, json, math, os, sys, time, urllib.request
import duckdb

LAKE = 'https://data.deadlock-api.com'
WINDOW_DAYS = int(os.environ.get('WINDOW_DAYS', 30))
BUDGET_MIN = float(os.environ.get('BUDGET_MIN', 75))
STATE = os.path.join(os.path.dirname(__file__), '..', 'state', 'days')
STARTED = time.time()
LOG_BASE = math.log(1.03)

def log(*a): print(*a, flush=True)
def out_of_time(): return (time.time() - STARTED) / 60 > BUDGET_MIN

# o servidor recusa o nome padrão do Python ("Python-urllib"): o robô se identifica
UA = 'pombo-gg-data/1.0 (+https://github.com/bryanomdias/pombo-gg-data)'
def http_json(url):
  req = urllib.request.Request(url, headers={'User-Agent': UA, 'Accept': 'application/json'})
  return json.load(urllib.request.urlopen(req, timeout=120))
manifest = http_json(LAKE + '/v1/manifest.json')
files = manifest['tables']['match_player']['files']
log(f"Data lake versão {manifest.get('version')} gerada em {manifest.get('generated_at')}; {len(files)} arquivos de match_player")

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET threads = 8; SET http_retries = 6; SET http_timeout = 120000;")
try: con.execute(f"SET custom_user_agent = '{UA}'")
except Exception: pass

def files_for(day_start, day_end):
  urls = []
  for f in files:
    lo_st, hi_st = f.get('min_start_time'), f.get('max_start_time')
    if lo_st is not None and hi_st is not None:
      if hi_st >= day_start and lo_st < day_end: urls.append(LAKE + '/' + f['key'])
    else:
      # arquivos residual/delta: lo/hi são horários de gravação, sempre depois do início da partida
      if (f.get('hi') or 0) >= day_start: urls.append(LAKE + '/' + f['key'])
  return urls

# tipos das colunas (para comparar data e modo do jeito certo)
probe = files_for(int(time.time()) - 2 * 86400, int(time.time()))[:1] or [LAKE + '/' + files[-1]['key']]
types = {r[0]: str(r[1]).upper() for r in con.execute("DESCRIBE SELECT * FROM read_parquet([" + ','.join("'" + u + "'" for u in probe) + "])").fetchall()}
def ts(col): return col if 'TIMESTAMP' in types.get(col, '') else f"to_timestamp({col})"
def mode_is(col, name, num):
  return f"CAST({col} AS VARCHAR) IN ('{name}', '{num}')"
log('Tipos: start_time=%s match_mode=%s' % (types.get('start_time'), types.get('match_mode')))

SQL = """
WITH raw AS (
  SELECT match_id, player_slot, created_at, duration_s, average_badge, hero_id, kills, deaths, assists, net_worth,
    "stats.gold_neutral_creep" AS gn, "stats.gold_treasure" AS gt, "stats.player_damage" AS pd,
    "stats.player_healing" AS ph, "stats.player_barriering" AS pb, "stats.boss_damage" AS bd, "stats.gold_denied" AS gd,
    "power_up_buffs.is_permanent" AS perm, "power_up_buffs.pickup_times_s" AS pt,
    "stats.teammate_healing" AS th, "stats.teammate_barriering" AS tb, "stats.damage_mitigated" AS dm,
    "stats.damage_absorbed" AS da, "stats.player_damage_taken" AS dt
  FROM read_parquet({files}, union_by_name = true)
  WHERE {st} >= TIMESTAMP '{start}' AND {st} < TIMESTAMP '{end}' AND {ranked} AND {normal} AND duration_s >= 600 AND average_badge >= 10
  QUALIFY row_number() OVER (PARTITION BY match_id, player_slot ORDER BY created_at DESC) = 1
), v AS (
  SELECT match_id, average_badge // 10 AS tier, hero_id AS hero,
    CASE WHEN duration_s < 1500 THEN 0 WHEN duration_s < 2100 THEN 1 ELSE 2 END AS bucket,
    duration_s / 60.0 AS mins,
    net_worth / mins AS souls,
    list_last(gn) / mins AS neutros,
    list_last(gt) / mins AS caixas,
    list_last(pd) / mins AS dano,
    CASE WHEN list_last(ph) IS NULL AND list_last(pb) IS NULL THEN NULL ELSE (coalesce(list_last(ph), 0) + coalesce(list_last(pb), 0)) / mins END AS cura,
    list_last(bd) / mins AS obj,
    list_sum(list_transform(range(1, len(perm) + 1), lambda i: CASE WHEN perm[i] THEN len(pt[i]) ELSE 0 END)) / mins AS buffs,
    list_last(gd) / mins AS negadas,
    (kills + assists) / greatest(deaths, 1) AS kda,
    -- papel no time: cura/escudo dados a aliados, dano evitado (mitigado + absorvido) e dano recebido
    CASE WHEN list_last(th) IS NULL AND list_last(tb) IS NULL THEN NULL ELSE (coalesce(list_last(th), 0) + coalesce(list_last(tb), 0)) / mins END AS aliados,
    CASE WHEN list_last(dm) IS NULL AND list_last(da) IS NULL THEN NULL ELSE (coalesce(list_last(dm), 0) + coalesce(list_last(da), 0)) / mins END AS mitigado,
    list_last(dt) / mins AS recebido
  FROM raw
)
SELECT * FROM v
"""

def fetch_day(day_start):
  day_end = day_start + 86400
  urls = files_for(day_start, day_end)
  if not urls: return {'matches': 0, 'cells': {}, 'files': 0}
  fmt = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
  # URLs vêm do manifesto do próprio data lake (só letras, números, / . - _)
  safe = [u for u in urls if all(ch.isalnum() or ch in ':/.-_' for ch in u)]
  sql = SQL.format(files='[' + ','.join("'" + u + "'" for u in safe) + ']', start=fmt(day_start), end=fmt(day_end),
                   st=ts('start_time'), ranked=mode_is('match_mode', 'Ranked', 4), normal=mode_is('game_mode', 'Normal', 1))
  con.execute("CREATE OR REPLACE TEMP TABLE day AS " + sql)
  matches = con.execute("SELECT count(DISTINCT match_id) FROM day").fetchone()[0]
  cells = {}
  for tier, hero, bucket, n in con.execute("SELECT tier, hero, bucket, count(*) FROM day GROUP BY ALL").fetchall():
    cells[f"{tier}|{hero}|{bucket}"] = {'n': n, 'm': {}}
  rows = con.execute(f"""
    SELECT tier, hero, bucket, metric, floor(ln(value + 1) / {LOG_BASE})::INTEGER AS bin, count(*) AS c, sum(value) AS s
    FROM (SELECT tier, hero, bucket, unnest([
      {{'metric':'souls','value':souls}},{{'metric':'neutros','value':neutros}},{{'metric':'caixas','value':caixas}},
      {{'metric':'dano','value':dano}},{{'metric':'cura','value':cura}},{{'metric':'obj','value':obj}},
      {{'metric':'buffs','value':buffs}},{{'metric':'negadas','value':negadas}},{{'metric':'kda','value':kda}},
      {{'metric':'aliados','value':aliados}},{{'metric':'mitigado','value':mitigado}},{{'metric':'recebido','value':recebido}}], recursive := true) FROM day)
    WHERE value IS NOT NULL AND value >= 0 GROUP BY ALL""").fetchall()
  for tier, hero, bucket, metric, b, c, s in rows:
    cell = cells.setdefault(f"{tier}|{hero}|{bucket}", {'n': 0, 'm': {}})
    h = cell['m'].setdefault(metric, [0.0, 0, {}])
    h[0] += s; h[1] += c; h[2][str(max(0, b))] = h[2].get(str(max(0, b)), 0) + c
  for cell in cells.values():
    for h in cell['m'].values(): h[0] = round(h[0], 2)
  return {'matches': matches, 'cells': cells, 'files': len(urls)}

os.makedirs(STATE, exist_ok=True)
today = int(time.time()) // 86400 * 86400
wanted = [today - (i + 1) * 86400 for i in range(WINDOW_DAYS)]
DAY_VERSION = 2  # 2 = inclui aliados/mitigado/recebido; dias de versão menor são refeitos
def day_version(name):
  try:
    with gzip.open(os.path.join(STATE, name), 'rt') as fh: return json.load(fh).get('v', 1)
  except Exception: return 0
have = {f[:10] for f in os.listdir(STATE) if f.endswith('.json.gz') and day_version(f) >= DAY_VERSION}
ymd = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime('%Y-%m-%d')
done = 0
failed = 0
for t in wanted:
  name = ymd(t)
  if name in have: continue
  if out_of_time(): log(f"Tempo da execução acabou; {name} e anteriores ficam para a próxima."); break
  t0 = time.time()
  try:
    day = fetch_day(t)
  except Exception as e:
    failed += 1
    log(f"  {name}: falhou ({e}); tenta de novo na próxima execução")
    if failed >= 3 and done == 0: break
    continue
  if day['matches'] < 100:
    log(f"  {name}: só {day['matches']} partidas no data lake, não salvo"); continue
  with gzip.open(os.path.join(STATE, name + '.json.gz'), 'wt') as fh: json.dump({'v': DAY_VERSION, 'matches': day['matches'], 'cells': day['cells']}, fh)
  done += 1
  log(f"  {name}: {day['matches']} ranqueadas ({day['files']} arquivos) em {round(time.time() - t0)} s")
log(f"Data lake: {done} dia(s) novo(s).")
if failed and not done: sys.exit(1)  # nada deu certo: o run.sh cai para a API
