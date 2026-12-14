#!/usr/bin/env bash
# Executado pelo GitHub Actions. Mantém o histórico diário no branch "state" (um único commit, não cresce).
set -euo pipefail
REPO_URL="https://github.com/${GITHUB_REPOSITORY}.git"
AUTH="$(git config --get http.https://github.com/.extraheader || true)"

# 1. traz o histórico salvo (se existir)
rm -rf state
if git ls-remote --exit-code --heads origin state >/dev/null 2>&1; then
  git -c http.https://github.com/.extraheader="$AUTH" clone --quiet --depth 1 --branch state "$REPO_URL" state
  rm -rf state/.git
else
  mkdir -p state
fi

# 2. histórico das partidas: primeiro pelo data lake público (arquivos Parquet; rápido e sem carregar o banco da API)
START=$(date +%s)
LAKE_OK=1
python3 -m pip install --quiet --user --break-system-packages duckdb 2>/dev/null || python3 -m pip install --quiet --user duckdb || LAKE_OK=0
if [ "$LAKE_OK" = 1 ]; then BUDGET_MIN=60 python3 scripts/lake.py || LAKE_OK=0; fi

# 3. página Heróis (no máximo a cada 3 h): pelo data lake; se falhar, pela API
HEROES_OK=0
if [ "$LAKE_OK" = 1 ]; then python3 scripts/heroes_lake.py && HEROES_OK=1 || echo "Página Heróis pelo data lake falhou"; fi
if [ "$HEROES_OK" = 0 ]; then node scripts/heroes.mjs || echo "Página Heróis falhou; tenta de novo na próxima execução"; fi

# 4. soma a janela e gera as médias (se o data lake falhou, baixa pela API com o tempo que sobrar)
ELAPSED=$(( ($(date +%s) - START) / 60 ))
if [ "$LAKE_OK" = 1 ]; then
  SKIP_FETCH=1 node scripts/build.mjs
else
  echo "Data lake indisponível; usando a API"
  BUDGET_MIN=$(( 80 - ELAPSED )) node scripts/build.mjs
fi

git config user.name "pombo-gg-bot"
git config user.email "pombo-gg-bot@users.noreply.github.com"

# 5. salva o histórico (sobrescreve o branch state com um commit só)
(
  cd state
  git init --quiet
  git checkout --quiet -b state
  git config user.name "pombo-gg-bot"
  git config user.email "pombo-gg-bot@users.noreply.github.com"
  git add -A
  git commit --quiet -m "Histórico $(date -u +%Y-%m-%d)"
  git -c http.https://github.com/.extraheader="$AUTH" push --quiet --force "$REPO_URL" state
)

# 6. publica as médias no main
git add data
if git diff --cached --quiet; then echo "Médias sem mudança"; exit 0; fi
git commit --quiet -m "Médias atualizadas $(date -u +%Y-%m-%d)"
# se alguém mexeu no main durante a execução (ex.: editou um script), junta antes de enviar
git pull --rebase --quiet origin main
git push --quiet
