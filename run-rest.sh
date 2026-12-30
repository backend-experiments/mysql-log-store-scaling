#!/usr/bin/env bash
# 1단계 묶음 비교 뒤의 측정. run.sh 를 실행하는 동안 고치지 않으려고 파일을 나눴다.
# 사용: ./run-rest.sh rest | <단계>
set -euo pipefail
export LOAD_IMAGE=mysql-log-store-scaling-load:rest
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

assign() { one assign 4000; }
kills()  { for i in 1 2 3; do echo "== kill $i"; kill_case app-1 1 1 app; kill_case app-100 100 1 app; kill_case db-durable 100 1 db; kill_case db-not-durable 100 0 db; done; }
delete() { for h in one chunk drop; do one delete $h "${RATE:-4000}"; done; }
part()   { one partread; }
shard()  { one shard 1 0 4000 3; two shard 2 0 4000 3; one shard 1 80 4000 3; two shard 2 80 4000 3; }
schema() { one schema pk 0; for s in autoinc autoidx levelidx fulltext; do one schema $s 4000; done; }
cache()  { one cache; }
burst()  { one burst 1 1; one burst 100 3; }
viewers(){ one viewers 0 250; one viewers 1000 16; }
hold()   { lock; one viewers 1000 16; docker compose down -v >/dev/null 2>&1; echo "== 끝 ($(date +%H:%M:%S))"; }  # 커넥션을 쥐지 못하던 결함을 고친 뒤 다시 측정
cpu2()   { DB_CPUS=2.0 one shard 1 0 4000 1; }
# 같은 도커 VM 을 쓰는 다른 실험과 겹치지 않게 잠금 폴더를 잡는다. 폴더가 있는 환경에서만 쓴다.
LOCK=${DOCKER_LOCK:-../_work/.docker-lock}
lock()   { [ -d "$(dirname "$LOCK")" ] || return 0; echo "== 잠금 대기 ($(date +%H:%M:%S))"; until mkdir "$LOCK" 2>/dev/null; do sleep 5; done; echo "mysql-log-store-scaling $(date '+%F %T')" >"$LOCK/owner"; trap 'rm -f "$LOCK/owner"; rmdir "$LOCK"' EXIT; echo "== 잠금 획득 ($(date +%H:%M:%S))"; }
rest()   { lock; assign; burst; shard; delete; schema; viewers; kills; cache; part; cpu2; docker compose down -v >/dev/null 2>&1; echo "== 끝 ($(date +%H:%M:%S))"; }
"$@"
