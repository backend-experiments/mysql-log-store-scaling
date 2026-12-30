#!/usr/bin/env bash
# 전체 측정. 사용: ./run.sh smoke | all | <단계>
set -euo pipefail
cd "$(dirname "$0")"
(cd load && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o ../build/load .)
docker compose build -q load
up() { docker compose down -v >/dev/null 2>&1 || true; docker compose up -d "$@" >/dev/null 2>&1; }  # 조건마다 빈 DB 에서 시작한다
id() { docker compose ps -aq "$1" 2>/dev/null || true; }
load() { DB1_ID=$(id db1) DB2_ID=$(id db2) docker compose run --rm -T "$@"; }
one() { echo "== $* ($(date +%H:%M:%S))"; up db1; load load "$@" >>reports/run.log 2>&1 || echo "실패: $*"; }
two() { echo "== $* ($(date +%H:%M:%S))"; up db1 db2; load load "$@" >>reports/run.log 2>&1 || echo "실패: $*"; }

kill_case() { # 이름 · 묶음 · 커밋 확정 · 종료 대상
  up db1
  DB1_ID=$(id db1) DB2_ID= docker compose run -d --name logkill load killrun "$2" 500 "$3" >/dev/null
  for _ in $(seq 60); do docker logs logkill 2>&1 | grep -q started && break; sleep 1; done
  sleep 20
  if [ "$4" = app ]; then docker kill logkill >/dev/null; else docker kill "$(id db1)" >/dev/null; sleep 2; docker kill logkill >/dev/null 2>&1 || true; docker compose start db1 >/dev/null 2>&1; fi
  docker rm -f logkill >/dev/null
  load load killcheck "$1" >>reports/run.log 2>&1
}

smoke()  { two smoke; }
batch()  { one batch 1 500 3; one batch 10 2000 1; one batch 100 4000 3; one batch 1000 4000 1; }
assign() { one assign 4000; }
kills()  { for i in 1 2 3; do echo "== kill $i"; kill_case app-1 1 1 app; kill_case app-100 100 1 app; kill_case db-durable 100 1 db; kill_case db-not-durable 100 0 db; done; }
delete() { for h in one chunk drop; do one delete $h "${RATE:-4000}"; done; }
part()   { one partread; }
shard()  { two shard 2 0 4000 3; one shard 1 80 4000 3; two shard 2 80 4000 3; }
schema() { for s in pk autoinc autoidx levelidx fulltext; do one schema $s 4000; done; }
cache()  { one cache; }
all()    { batch; assign; kills; delete; part; shard; schema; cache; docker compose down -v >/dev/null 2>&1; echo "== 끝 ($(date +%H:%M:%S))"; }
"$@"
