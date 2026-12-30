# 실시간 Kafka 판정기

이 디렉터리는 default 네임스페이스의 live-decision Deployment 하나만 관리한다.
초기 복제본은 0이다. 기존 live-spark-decision과 live-redis-consumer의 소유권은 가져오지 않는다.
최초 이미지는 Jenkins CI #79의 data06 게시 기록을 사용한다. 판정기 자체의 배포 성공 기록은 별도로 확인해야 한다.

- live-web-20261214-run에서 실행 ID와 두 토픽을 읽는다. nov-full-20261212-run에서는 보존 시간만 읽는다.
- LIVE_STATE_TOPIC은 실행 ID 앞에 live-judge-를 붙인 예정 이름이다. RUN_ID 뒤에 선언한다.
- CPU와 메모리는 최초 검토용 값이다. 전환 전 상태 복원에 필요한 메모리와 노드 여유를 확인한다.
- 로컬 렌더링은 저장소 루트에서 kubectl kustomize apps/live-decision으로 확인한다.

## 최초 전환 보류 조건

현재 복제본 0과 CI #79 이미지는 대기용이다. 새 Consumer 이미지의 인계 검사 통과와 digest 확인 후에만 전환을 검토한다. 최초 인계 인자를 상시 Deployment에 넣지 않는다.

1. 원본 토픽의 LogAppendTime, Redis DB 1과 기존 소비 그룹, 하위 소비자의 read_committed를 확인한다. 실행별 live-judge-<실행 ID> 상태 토픽은 단일 파티션, compact, 복제 3, 최소 ISR 2와 실제 ISR 2 이상이 필요하다.
2. 입력을 멈추고 Spark와 Redis 지연이 0인지 확인한다. 마지막 완료 체크포인트와 토픽을 보존하고 기존 판정기를 정지한다. spark_next에는 Spark가 완료한 파티션별 다음 위치를 기록한다. 과거 조회 건수나 원본 끝 위치로 대신하지 않는다.
3. CD_STREAM_RUN_ID와 일치하는 run, journal, broker 해시, image, spark_next, ingress_paused, spark_stopped, checkpoint_preserved, isolation, redis_db, spark_lag, redis_lag를 window.json에 기록한다. 엔코아 ci-cd에서 python argocd/live_guard.py window.json으로 검사 인자를 만든다. 이 명령은 Kafka에 접속하지 않는다.
4. 승인된 점검 창에서 같은 이미지와 경계로 --check-handoff --retained-handoff 검사를 수행한다. 보존 구간 대조와 상태 복원, LIVE_HANDOFF_CHECKED 및 LIVE_HANDOFF_VERIFIED 로그를 확인한다. --verified-log FILE을 추가하면 경계가 일치할 때 최초 실행 인자만 출력한다. 실행 직전에 이미지, 클러스터, 토픽, 오프셋과 단일 소유권을 다시 확인한다.
5. 최초 기동은 별도 승인과 복제본 검증 정책 변경이 필요하다. 기존 파드 0, 신규 Recreate 파드 1개만 허용한다. --worker-evidence 증빙에 revision, uid, report와 handoff(위 기록 및 check_log)를 포함한다. 첫 처리 위치와 Redis 소비 위치가 일치한 후 입력을 재개한다.
6. 오류 시 입력을 계속 차단하고 신규 판정기 종료를 확인한다. 새 기록이 없고 경계가 그대로인 경우에만 기존 체크포인트 복구를 검토한다. 쓰기가 발생했거나 불명확하면 양쪽 위치와 상태를 대조하기 전까지 Spark를 재시작하지 않는다.
