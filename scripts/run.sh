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

# 2. baixa os dias que faltam e recalcula as médias
node scripts/build.mjs

git config user.name "pombo-gg-bot"
git config user.email "pombo-gg-bot@users.noreply.github.com"

# 3. salva o histórico (sobrescreve o branch state com um commit só)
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

# 4. publica as médias no main
git add data
if git diff --cached --quiet; then echo "Médias sem mudança"; exit 0; fi
git commit --quiet -m "Médias atualizadas $(date -u +%Y-%m-%d)"
git push --quiet
