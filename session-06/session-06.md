# 6회차 학습 기록 — Compaction과 테이블 관리 전략

> 광고 이벤트 레이크하우스 구축기 · 6회차
> 주제: 작은 파일(Small Files)을 합치고(Compaction), 테이블 유형별 정책을 짜고, 동시성 충돌까지 운영 루틴으로 만든다
> 환경: AWS Glue Catalog + S3, Spark 3.5.3 / Iceberg 1.5.2 (Docker)

---

## 0. 한 줄 정리

5회차는 **snapshot을 정리**했지만, **살아있는 최신 snapshot 안의 작은 파일은 그대로 남는다.**
6회차는 그 작은 파일·delete 파일·manifest를 **합쳐서(Compaction)** 쿼리를 빠르게 만들고, 5회차 도구(expire/orphan)와 합쳐 **매일 도는 운영 루틴**으로 만든다.

가장 크게 잡은 멘탈 모델:

1. **"정리(5회차)"와 "합치기(6회차)"는 다른 문제다.** expire는 미참조 파일을 지울 뿐, *참조 중인 작은 파일*은 손대지 못한다. 그래서 Compaction이 따로 필요하다.
2. **Compaction은 데이터를 바꾸지 않는다 — 물리적으로 다시 묶을 뿐.** 새 파일을 만들면 이전 파일이 미참조가 되고, 실제 디스크 삭제는 **5회차 expire가 같이 돌아야** 일어난다.
3. **procedure마다 정리 대상이 다르다.** 하나로 다 안 된다 (data / delete / manifest / metadata는 다른 레이어).

---

## 1. Small Files 문제 — 왜 나쁜가

스트리밍이 30초마다 쓰면 150KB짜리 작은 parquet이 하루 수백 개 쌓인다. 이상적 파일 크기는 **128MB~1GB**. (이건 내가 실제로 작업하면서 겪은 문제!)

**작은 파일의 4가지 부작용 (같이 나타나며, 하나만 못 고친다):**

| 문제                   | 원인                                 | 증상                |
| ---------------------- | ------------------------------------ | ------------------- |
| 매니페스트 비대화      | 파일마다 manifest entry              | metadata 읽기 느림  |
| 파일 열기 오버헤드     | S3 객체마다 별도 HTTP 요청           | 쿼리 latency 증가   |
| S3 API 비용            | LIST/GET 호출 수 × 단가              | 스토리지 비용 몇 배 |
| Parquet 압축 효율 저하 | 파일마다 footer/column metadata 중복 | 스토리지 공간 낭비  |

**측정은 메타 테이블로:**

```sql
SELECT COUNT(*) total_files, AVG(file_size_in_bytes) avg_bytes,
       MIN(file_size_in_bytes) min_bytes, SUM(file_size_in_bytes) total_bytes
FROM glue_catalog.ad_lakehouse.raw_events.files;
-- avg 150KiB 같으면 "너무 작음" 신호. .manifests, .snapshots 개수도 같이 본다.
```

---

## 2. 4가지 maintenance procedure

> 이 부분은 내가 개인적으로 헷갈려서 AI의 도움으로 작성하였다.

procedure = `CALL 카탈로그.system.이름(...)` 형태로 부르는 **테이블 정리 도구**. 데이터 내용은 그대로 두고 파일/메타데이터 구조만 재정비한다.

| procedure                       | 정리 대상                    | 안 하면                  |
| ------------------------------- | ---------------------------- | ------------------------ |
| `rewrite_data_files`            | 작은 **데이터** 파일         | manifest 비대, 쿼리 느림 |
| `rewrite_position_delete_files` | **MOR position delete** 파일 | 매 읽기마다 merge 비용   |
| `rewrite_equality_delete_files` | **equality delete** (Flink)  | 본 강의 환경엔 거의 없음 |
| `rewrite_manifests`             | **manifest** 파일 자체       | 쿼리 플래닝 단계 부하    |

> 여기에 5회차의 `expire_snapshots` + `remove_orphan_files`까지 더하면 **6가지 운영 도구**가 매일 같이 돈다.

### 2-1. rewrite_data_files — bin-pack vs sort vs z-order

같은 procedure, `strategy`만 다르다.

- **bin-pack** (기본): 작은 파일 → 큰 파일로 **크기만** 맞춰 묶음. 가장 싸고 빠름.
- **sort**: 묶으면서 **정렬**까지. 같은 `campaign` 값이 같은 파일에 모여 → `WHERE campaign=123`이 파일 대부분을 건너뜀(**File Pruning**).
- **z-order** (개념만): 여러 컬럼 동시 정렬. `WHERE a=X AND b=Y` 둘 다 효과.

**sort 효과 검증은 시간이 아니라 EXPLAIN의 "Files scanned"로:**

```sql
EXPLAIN FORMATTED SELECT campaign, COUNT(*) FROM ...raw_events WHERE campaign = 12345;
-- sort 전: Files scanned 3 / 120  →  sort 후: 1 / 3  (스캔 파일 격감)
-- 쿼리 시간만 보면 캐시 효과가 섞여 헷갈린다.
```

### 2-2. 핵심 옵션

- `where` → **부분 컴팩션** (전체는 비쌈 → 최근 3~7일 파티션만). 최근 1일은 streaming 영역으로 비워둠(충돌 회피).
- `partial-progress.enabled` → 큰 잡 **안전장치**. false면 실패 시 전체 롤백, true면 commit된 분은 살아남고 남은 분만 재시도. 대용량이면 거의 항상 true.
- `target-file-size-bytes` 목표 크기 · `min-input-files` 이보다 적으면 실행 안 함 · `max-concurrent-file-group-rewrites` 병렬 수(낮추면 충돌↓).

### 2-3. rewrite_position_delete_files — MOR delete 정리 (COW/MOR 복습)

- **COW**: 한 행 삭제 시 파일 전체를 다시 씀 (읽기 빠름, 쓰기 무거움).
- **MOR**: 삭제를 **position delete 파일에 따로** 기록 → 읽을 때 데이터+delete를 합쳐서(merge) 보여줌 (쓰기 가벼움, 읽기 비용↑).
- delete 파일이 쌓이면 매 읽기마다 merge 비용 → `rewrite_position_delete_files`로 정리.
- **★ data 컴팩션과 항상 같이 돌려야 한다.** 한쪽만 하면 짝이 안 맞아 manifest가 더 비대해진다.
- `.files`의 `content`로 확인: `0`=데이터, `1`=position delete, `2`=equality delete.

### 2-4. rewrite_manifests — manifest 자체 합치기

manifest = "어떤 데이터 파일이 있나 + 각 파일 통계"를 담은 색인. 쿼리 플래닝 때 먼저 읽는다.
데이터 파일을 아무리 합쳐도 **manifest는 안 줄어든다** → 그래서 별도 procedure. 작은 manifest를 큰 manifest로 합치고 파티션별 재구성 → partition pruning 효율↑.

---

## 3. 테이블 유형별 전략 — 한 정책 ≠ 전 테이블

쓰기 패턴 + 쿼리 패턴으로 분류해서 다르게 관리한다.

| 특성               | 예시              | 전략      | 조건        |
| ------------------ | ----------------- | --------- | ----------- |
| 대용량·변경 적음   | 임베딩, 과거 로그 | 보수적    | 파일 20개+  |
| 스트리밍·쓰기 빈번 | raw_events        | 균형적    | 10개+, 매일 |
| 소규모·자주 갱신   | campaign_summary  | 공격적    | 파일 5개+   |
| append·분석        | fact_table        | Sort 기반 | 주 1회 sort |

**정책은 TBLPROPERTIES(DDL)에 박는다** → 사람마다 다르게 안 돌리고 코드 리뷰 대상이 됨:

```sql
ALTER TABLE ...raw_events SET TBLPROPERTIES (
  'write.target-file-size-bytes'              = '268435456',  -- 256MB
  'write.metadata.previous-versions-max'      = '20',
  'write.metadata.delete-after-commit.enabled'= 'true'
);
```

> **중요 구분 (시험 포인트):** `expire_snapshots`(5회차)는 **snapshot**을 정리하지만, `previous-versions-max` + `delete-after-commit.enabled`는 **metadata.json 파일 자체**를 매 commit마다 자동 정리한다. 스트리밍은 commit이 잦아 후자를 안 켜면 metadata.json이 수만 개 쌓인다. **둘 다 켜야 완전.**

---

## 4. 통합 운영 루틴 — 순서가 중요

```
①rewrite_data_files  ②rewrite_position_delete_files  ③rewrite_manifests
        └─────── 새 파일 만들고 이전 파일을 "미참조"로 만듦 ───────┘
                          ↓
④expire_snapshots   → 미참조 파일을 삭제 대상으로 표시
                          ↓
⑤remove_orphan_files → 어디에도 안 잡힌 잔재(실패한 커밋 등) 청소 (주 1회)
```

이 5단계가 한 사이클. 8회차에서 Airflow DAG로 자동화한다.

---

## 5. 동시성 충돌 — Optimistic Concurrency (OCC)

Iceberg는 **잠금이 없다.** 모든 쓰기가 "내가 본 metadata가 그대로 있을 것"이라 믿고 commit한다.
컴팩션이 S100 기준으로 도는 동안 streaming MERGE가 같은 파일을 S101로 바꾸면 → 컴팩션 commit이 **"내 base가 사라졌다"며 conflict** → retry 또는 fail. **운영에서 가장 자주 보는 문제.**

**충돌 회피 4패턴:**

- **시간대 분리**: 컴팩션은 streaming 한가한 02~04시
- **where 필터**: 최근 1일은 컴팩션 제외 (streaming 영역)
- **partial-progress**: 충돌해도 commit된 분은 생존
- **병렬 수 낮추기**: `max-concurrent-file-group-rewrites`↓ → 충돌 확률↓

---

## 6. 번외 — AWS S3 Tables

2024.12 발표. S3가 Iceberg를 네이티브로 이해하는 새 리소스(Table Bucket).
컴팩션·snapshot 만료·고아 정리를 **AWS가 자동 수행**(우리가 Spark job으로 직접 하던 걸 위임).
트레이드오프: 세부 튜닝 폭 제한 + 별도 비용(직접 운영보다 비쌀 수 있음, Onehouse 등 벤치마크). **존재만 알면 됨**, 도입 판단은 별개.

---
