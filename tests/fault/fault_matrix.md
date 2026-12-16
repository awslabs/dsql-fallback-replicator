# Fault matrix

The failure scenarios the replicator is built for, how each is detected, what the replicator does
and what it means for the data. Each row has exactly one test under `tests/fault/`: its docstring
starts with the row ID (`A<n>: <scenario>`) and has one `Requirements: ...` line equal to the row's
last cell. `test_matrix.py` checks both. To add a scenario, append a row with the next ID and its
test; never renumber an existing row.

**설계 원칙**: Kinesis가 내구성 있는 버퍼이고, 타깃 DB 트랜잭션이 유일한 진실 지점이다. 복제기 프로세스는 상태 없는 소비자이며 언제 죽어도 된다. 모든 진행 상태는 타깃 데이터와 같은 트랜잭션으로 커밋된다(7-1). 적용은 멱등하다(5, 6). 이 두 가지가 지켜지면 아래 대부분의 시나리오는 "재시작하면 된다"로 귀결된다.

| ID | 시나리오 | 감지 | 기대 동작 | 데이터 영향 | 요구사항 |
|---|---|---|---|---|---|
| A1 | EC2 재시작 / 프로세스 crash | systemd | 재시작 → 리스 인수(같은 instance-id면 즉시, 아니면 TTL 만료 후) → shard별 체크포인트에서 재개. 마지막 배치는 커밋됐으면 LWW가 건너뛰고, 안 됐으면 다시 적용 | 없음 | 1-6, 3-2, 3-12, 7-4, 7-7 |
| A2 | 커밋 요청 후 응답 전 연결 단절 | DB 드라이버 예외 | 결과 확인 없이 같은 배치 재적용 | 없음 | 7-7 |
| A3 | 타깃 Aurora failover | 연결 단절, read-only 오류 | 배치 롤백 간주 → 풀 폐기 → writer DNS 재해석 → writer 확인 → 배치 재적용 | 지연만 증가 | 8-2, 8-13 |
| A4 | 타깃 Aurora 장기 다운 | 연결 실패 반복 | 백오프 재시도 무한. 체크포인트 전진 없음. Kinesis가 버퍼. 다운 중 status는 UNAVAILABLE(run이 마지막으로 본 지연과 안전 여유). 타깃이 돌아오면 판정 DEGRADED(`canary_lag`, `headroom_low`), 보관 기간에 다가가면 BROKEN(`headroom_critical`), 판정이 바뀔 때 run의 SNS 알림 | 다운타임 < Kinesis 보관 기간이면 없음 | 8-1, 8-12, 14-7 |
| A5 | 타깃 다운 > Kinesis 보관 기간 | `GetShardIterator` 실패 / 체크포인트 범위 밖 | `fatal` 중단, 유실 가능성 명시. 운영자가 `checkpoint reset` + `snapshot` 재베이스라인 | 유실 → snapshot으로 복구 | 3-7, 8-17(g), 12 |
| A6 | 소스 DSQL 다운 | CDC 레코드 유입 중단, `GetStream` 실패 | idle 유지. 카탈로그 캐시로 디코딩 계속. `GetStream` 실패는 경고만 | 없음 (DSQL이 미전달 변경 1주일 보관) | 8-8, 17-6, 17-7 |
| A7 | 소스 DSQL 복구 직후 burst | 수신률 급증, 메모리/풀 압박 | backpressure로 읽기 속도 조절 | 지연 일시 증가 | 8-10, 9-5 |
| A8 | CDC 스트림 `IMPAIRED` | `GetStream`, `IsImpaired` 지표 | 경고 + `statusReason.error` 기록. DSQL이 자동 재시도하므로 복제기는 계속 | 지연 증가 | 8-8 |
| A9 | CDC 스트림 `FAILED` | `GetStream` | Kinesis 잔여 소비 → "재생성 + snapshot 필요" 명시 후 종료 | 스트림 실패 시점 이후 유실 → snapshot으로 복구 | 8-8, 8-17(f), 12 |
| A10 | Kinesis 스로틀링 | `ProvisionedThroughputExceededException` | 지터 백오프 재시도 | 지연 증가 | 3-8 |
| A11 | Kinesis resharding | shard 닫힘, 자식 shard 출현 | 부모 끝까지 소비 → 자식 시작. 체크포인트에 부모 계보 기록 | 없음 | 3-4, 3-5, 7-9 |
| A12 | iterator 만료 | `ExpiredIteratorException` | 체크포인트 기준 재발급 | 없음 | 3-6 |
| A13 | 특정 레코드 적용 실패 (`permanent`) | 커밋 실패 → 분류기 | 배치 이분 탐색 → 레코드 격리 → DLQ → 나머지 커밋 → 체크포인트 전진 | 해당 행만 미반영. `dlq replay`로 복구 | 8-3, 8-4, 8-5, 8-7 |
| A14 | 일시적 DB 오류 (deadlock, lock timeout) | 분류기 `transient` | 배치 백오프 재시도. DLQ로 가지 않음 | 없음 | 8-1, 8-3 |
| A15 | DLQ 누적 임계값 초과 | DLQ 카운터 | `fatal` 중단 + 알림 | 추가 손상 방지 | 8-6, 8-9 |
| A16 | DLQ replay | 운영자 | 정상 경로(LWW 포함) 통과. 더 새로운 값이 있으면 건너뛰고 보고 | 오래된 값으로 덮어쓰지 않음 | 8-7 |
| A17 | chunked 레코드 fragment 미완 | 타임아웃 | 경고 → 최대 대기 후 DLQ. 재전달 시 같은 `chunk_id`로 이어 붙임 | 해당 행만 지연/미반영 | 4-5, 4-6 |
| A18 | CRC32C 불일치 | 재조립 검증 | DLQ, fragment 버퍼 유지 | 해당 행만 | 4-4 |
| A19 | DSQL DDL (컬럼 추가/삭제) | 레코드 컬럼 집합 ≠ 캐시 | 즉시 카탈로그 재조회 → 매핑 재도출 → 정책 적용 | 정책에 따라 없음/DLQ/중단 | 6-9, 6-10, 17-8, 17-9 |
| A20 | 두 번째 인스턴스 기동 | 리스 획득 실패 | 시작 거부 + 소유자 정보 출력 | 없음 | 3-10, 3-12 |
| A21 | 실행 중 리스 상실 (네트워크 분리 후 다른 인스턴스 인수) | 하트비트 실패, 체크포인트 UPDATE 0건 | 커밋 중단 후 종료 | 없음 (조건부 UPDATE가 이중 커밋 차단) | 3-13, 3-14 |
| A22 | crash loop (설정 오류 등) | 연속 `fatal` N회 | sentinel 생성 → systemd 재시작 중단 → 알림. `run --clear-sentinel`로 해제 | 없음 | 8-11, 8-17(i) |
| A23 | 디스크 가득 (로그) | 로깅 실패 | 상태는 모두 타깃 DB에 있으므로 복제 자체는 영향 없음. 로그는 journald/CloudWatch Logs로 보내도록 권고 | 없음 | 7-8 |
| A24 | 설정 파일 변경 | 재시작 시 | `init` 검증 재수행. 매핑 변경은 `mapping show`로 확인 | 없음 | 2-2 |
| A25 | 두 shard worker가 같은 PK를 동시에 적용 | 없음 (정상 동작) | 워터마크 행 조건부 갱신이 직렬화. `ts_ns` 큰 쪽만 승자 | 없음 | 5-2-1 |
| A26 | snapshot 중 `run`이 T 이후 INSERT를 먼저 적용 | 없음 (정상 동작) | snapshot의 삭제는 ts=T LWW이므로 워터마크 > T인 행은 삭제 안 함 | 없음 | 12-6-1-1 |
| A27 | 9 MiB 레코드 수백 개 연속 도착 | 배치 바이트 상한 | 레코드 단독 배치, 메모리 상한 backpressure | 지연 | 9-3-1, 9-5 |
| A28 | 프로세스 hang (죽지 않고 멈춤) | 내부 watchdog: 진행 없음 + 레코드 유입 중 + 대기 상태 아님 | 자가 종료 → systemd 재시작 | 없음 | 8-15 |
| A29 | Kinesis 스트림 삭제 후 같은 이름으로 재생성 | 메타의 스트림 ARN·생성 시각 불일치 | `fatal` "스트림 교체됨". 운영자가 acknowledge + snapshot | 공백 → snapshot으로 복구 | 7-13 |
| A30 | CloudWatch/SNS 장애 | 발행 실패 | 복제는 계속. 실패 카운터 + 로그 경고 | 없음 (관측만 손실) | 8-16 |
| A31 | 트랜잭션 중 프로세스 멈춤 (락 보유) | DB 세션 타임아웃 | `idle_in_transaction_session_timeout` 등으로 DB가 세션 종료 | 없음 | 7-11 |
| A32 | 레코드 유실 (Kinesis 또는 복제기 버그) | `tx_ledger` `incomplete`, 레코드 수지 불일치 | status 판정 BROKEN(`incomplete_tx`, `record_balance`)과 run의 SNS 알림. 운영자가 `admin checkpoint replay`로 Kinesis에서 해당 구간 재적용. Kinesis 보관 기간 밖이면 `admin snapshot --tables` | 보관 기간 안이면 복구 가능 | 19-3, 19-9, 19-16, 12-6 |
| A33 | 복제가 조용히 멈춤 (레코드 유입 0인데 지표 정상) | 카나리 지연 증가 / `canary_stalled` | status 판정 BROKEN(`canary_stalled`)과 run의 SNS 알림. CDC 스트림·Kinesis·복제기 순으로 점검 | 지연 | 19-7 |
| A34 | 값 불일치 (타입 변환 버그 등) | 지속 검증 체크섬 불일치 | status 판정 DEGRADED(`verify_mismatch`)와 run의 SNS 알림, 불일치 PK 기록. 복제는 계속. 다음 순환에 재확인 | 해당 청크 | 19-13 |
| A35 | 자식 행이 부모보다 먼저 도착 (FK) | 없음 (FK 검사 비활성) | 그대로 적용. 부모 도착 시 정합. cut back 전 orphan 스캔 | 중간 상태 orphan, 수렴 후 없음 | 20-1, 20-16 |
| A36 | 부모 DELETE가 자식 DELETE보다 먼저 도착 (FK) | 없음 (CASCADE 비활성) | 부모만 삭제. 자식 DELETE 도착 시 삭제 | 중간 상태 orphan, 수렴 후 없음 | 20-1, 20-2 |
| A37 | UNIQUE 값 교환, 같은 배치 | 1062 / 23505 | 배치 내 delete-then-insert로 재적용 | 없음 | 20-6(a) |
| A38 | UNIQUE 값 교환, 다른 배치 | 1062 / 23505 | hold → 보유 행 변경 도착 시 재시도 → 해결. 1시간 초과 시 DLQ | 지연 | 20-6(b), 20-7, 20-9 |
| A39 | hold끼리 상호 차단 | 재시도 반복 실패 | hold 집합 전체 delete-then-insert | 없음 | 20-8 |
| A40 | CHECK/NOT NULL 위반 | 엔진 오류 | `permanent` → DLQ (변환 버그 신호) | 해당 행 | 20-12 |
| A41 | MySQL 트리거 발화 | `init` 감지 | `drop-and-restore` / `guard-variable` / `keep` 선택 강제 | 선택에 따름 | 20-15 |
| A42 | cut back 후 DSQL 복구, 미전달 CDC 1주일치 도착 | 동결 플래그 | `run`이 배치 롤백 후 종료 코드 4로 종료. systemd 재시작 안 함 | 없음 (동결 없었다면 애플리케이션 쓰기 덮어씀) | 18-10~12 |
| A43 | 타깃(Aurora) 스키마 변경 | 주기 재조회 또는 "unknown column" 오류 | 카탈로그 재조회 → 매핑 재도출 → 정책 | 정책에 따름 | 17-11-1, 17-11-2 |
| A44 | 설정이 다른 DSQL 클러스터를 가리킴 | 캐시 cluster ID 불일치 | 시작 거부 | 없음 | 17-11-3 |
| A45 | 타깃 비밀번호 회전 | 인증 실패 | 시크릿 재조회 후 1회 재시도 | 없음 | 2-4-1 |
| A46 | 복제기 업그레이드 후 메타 스키마 불일치 | `meta_version` | `fatal` + `init` 안내 | 없음 | 1-11 |
| A47 | cut over 후 DSQL에 새 테이블 생성 | 카탈로그 재조회에서 미매핑 테이블 | `DEGRADED` "rollback would lose them". 운영자가 편입 또는 제외 선언 | 편입 전까지 해당 테이블 미복제 | 17-11-4 |
| A48 | 정방향 CDC가 살아 있는 상태로 복제기 시작 | 감지 불가. `init` 선언 요구 | `--forward-cdc-stopped` 없으면 `init` 실패 | 선언이 틀리면 양방향 루프 | 2-4-3 |
