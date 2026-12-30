# 실험 구성 설계

이 문서는 실험이 어떤 구성 요소로 이루어지고, 로그 한 줄이 생겨서 화면에 도착하기까지 무엇을 거치는지 답합니다. 비교 조건과 판정 기준은 [method.md](method.md), 결과는 [results.md](results.md) 에 있습니다.

## 시스템 컨텍스트 다이어그램

실험을 실행하는 사람과 부하 프로그램, 로그 저장소가 무엇을 주고받는지 보여 줍니다.

```mermaid
flowchart LR
  U(["실험 실행자"])
  L["부하 프로그램<br/>로그를 만들어 저장하고<br/>보는 사람의 조회를 흉내 냄"]
  D[("로그 저장소<br/>MySQL 1대 또는 2대")]
  U -->|"단계와 조건 지정"| L
  L -->|"벌크 인서트 · 이어 보기 · 검색 (SQL)"| D
  L -->|"측정 기록 (JSON)"| U
```

## 컨테이너 다이어그램

따로 실행되는 단위와 그 사이의 통신을 보여 줍니다. 두 번째 DB 는 샤딩 단계에서만 실행합니다.

```mermaid
flowchart LR
  R["실행 스크립트<br/>run.sh · run-rest.sh"]
  L["부하 프로그램<br/>Go · CPU 1.5개"]
  A[("첫 번째 DB<br/>MySQL · CPU 1개 · 메모리 1GB<br/>디스크 쓰기 초당 1,000회")]
  B[("두 번째 DB<br/>같은 사양")]
  F["reports/<br/>측정 기록"]
  R -->|"조건마다 빈 DB 로 시작"| A
  R -->|"단계 실행"| L
  L -->|"나머지가 1인 인스턴스"| B
  L -->|"나머지가 0인 인스턴스"| A
  L -->|"CPU · 디스크 쓰기 횟수와 지연"| F
```

어느 DB 에 저장할지는 인스턴스 ID 를 DB 대수로 나눈 나머지로 정합니다. 인스턴스 하나의 로그는 모두 한 DB 에 있으므로 이어 보기는 DB 한 대만 조회합니다.

## 기본 테이블

```sql
CREATE TABLE instance_log (
  instance_id BIGINT        NOT NULL,
  seq      INT           NOT NULL,
  log_date DATE          NOT NULL,
  ts_ms    BIGINT        NOT NULL,
  level    VARCHAR(5)    NOT NULL,
  msg      VARCHAR(1000) NOT NULL,
  PRIMARY KEY (instance_id, seq, log_date)
);
```

InnoDB 는 기본 키 순서로 행을 저장합니다. 기본 키가 인스턴스 ID 로 시작하므로 인스턴스 하나의 로그가 순번대로 모여 있고, 이어 보기는 마지막으로 본 순번 다음부터 필요한 줄만 읽습니다.

## 동적 다이어그램: 저장과 이어 보기

```mermaid
sequenceDiagram
    participant B as 애플리케이션 인스턴스
    participant Q as 대기열 (인스턴스마다 정해짐)
    participant W as 쓰기 연결
    participant D as DB
    participant V as 보는 사람
    B->>Q: 로그 한 줄 (순번 포함)
    Note over Q: 100줄이 차거나 100밀리초가 지나면
    W->>Q: 묶음을 꺼냄
    W->>D: 벌크 인서트 한 번, 커밋 한 번
    D-->>W: 디스크에 확정
    loop 1초마다
        V->>D: 마지막으로 본 순번 다음부터 조회
        D-->>V: 새로 저장된 줄
    end
```

인스턴스 하나의 로그는 쓰기 연결 하나가 순서대로 저장합니다. 여러 연결이 나눠 저장하면 뒤 순번이 먼저 커밋될 수 있고, 그 순간 조회한 화면은 뒤 순번을 마지막으로 기억해 앞 순번을 다시 읽지 않습니다.
