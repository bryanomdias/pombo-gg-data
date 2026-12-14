# pombo-gg-data

Médias pré-calculadas para a análise de partidas do POMBO.GG.

Todo dia às 03:17 (Brasília) o GitHub Actions baixa ranqueadas recentes da [Deadlock API](https://deadlock-api.com)
e salva, para cada herói × elo × faixa de duração, a distribuição de cada métrica em `data/bench-<tier>.json`
(`bench-all.json` junta todos os elos). O site lê esses arquivos pelo jsDelivr.

Para rodar na hora: aba **Actions** → **Atualizar médias** → **Run workflow**.
