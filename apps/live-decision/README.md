# 실시간 Kafka 판정기

이 디렉터리는 default 네임스페이스의 live-decision Deployment 하나만 관리한다.
인계 후 복제본은 1개이며 Recreate로 교체한다. 기존 live-spark-decision과 live-redis-consumer의 소유권은 가져오지 않는다.
운영 이미지는 Jenkins CI #96의 candidate.json과 ci-success.json이 가리키는 data06-sha-1ad9384다. 이미지 게시 성공과 판정기 최초 기동은 별도로 확인한다.

- live-web-20261214-run에서 실행 ID와 두 토픽을 읽는다. nov-full-20261212-run에서는 보존 시간만 읽는다.
- LIVE_STATE_TOPIC은 실행 ID 앞에 live-judge-를 붙인 전용 상태 토픽이다. RUN_ID 뒤에 선언한다.
- CPU와 메모리는 최초 검토용 값이다. 전환 전 상태 복원에 필요한 메모리와 노드 여유를 확인한다.
- 로컬 렌더링은 저장소 루트에서 kubectl kustomize apps/live-decision으로 확인한다.

## 운영 상태와 자동 배포 조건

기존 live-spark-decision은 0개로 유지한다. 상태 토픽에서 복원하므로 상시 실행에 최초 인계 인자를 추가하지 않는다.
GitOps main의 복제본이 1로 반영되기 전에는 동기화하지 않는다. Jenkins의 실시간 실행 ID와 소유권 검증을 통과한 후에만 자동 배포를 허용한다.
기존 Spark를 다시 켜기 전에는 신규 판정 결과와 양쪽 처리 위치를 대조한다.

## 최초 전환 기록 및 재구축 절차

최초 인계 전 대기 단계에서만 복제본을 0으로 둔다. 실제 전환 전에 CI 게시 digest와 대기 Deployment의 이미지를 대조하고, Argo CD Application은 자동 동기화가 꺼진 상태로 등록한다. 최초 인계 인자를 상시 Deployment에 넣지 않는다.

1. 원본 토픽의 LogAppendTime, Redis DB 1과 기존 소비 그룹, 하위 소비자의 read_committed를 확인한다. 실행별 live-judge-<실행 ID> 상태 토픽은 단일 파티션, compact, 복제 3, 최소 ISR 2와 실제 ISR 2 이상이 필요하다.
2. 입력을 멈추고 Spark와 Redis 지연이 0인지 확인한다. 마지막 완료 체크포인트와 토픽을 보존하고 기존 판정기를 정지한다. spark_next에는 Spark가 완료한 파티션별 다음 위치를 기록한다. 과거 조회 건수나 원본 끝 위치로 대신하지 않는다.
3. CD_STREAM_RUN_ID와 일치하는 run, journal, broker 해시, image, spark_next, ingress_paused, spark_stopped, checkpoint_preserved, isolation, redis_db, spark_lag, redis_lag를 window.json에 기록한다. 엔코아 ci-cd에서 python argocd/live_guard.py window.json으로 검사 인자를 만든다. 이 명령은 Kafka에 접속하지 않는다.
4. 승인된 점검 창에서 같은 이미지와 경계로 --check-handoff --retained-handoff 검사를 수행한다. 보존 구간 대조와 상태 복원, LIVE_HANDOFF_CHECKED 및 LIVE_HANDOFF_VERIFIED 로그를 확인한다. `--staged staged.yaml --verified-log FILE`을 추가하면 대기 Deployment의 이미지와 동결 경계를 확인한 뒤 최초 실행 인자만 출력한다. staged.yaml은 복제본 0일 때 저장한 Kustomize 렌더링 결과다. 실행 직전에 이미지, 클러스터, 토픽, 오프셋과 단일 소유권을 다시 확인한다.
5. 최초 기동은 별도 승인 후 진행한다. 기존 Spark 파드가 0개일 때만 같은 이미지로 일회성 인계를 수행한다. 인계 작업이 완전히 종료되고 상태 토픽의 커밋 위치를 확인한 뒤에만 별도 변경으로 복제본을 1로 전환한다. 상시 Deployment는 인계 인자 없이 Recreate 파드 1개만 허용한다. --worker-evidence 증빙에 revision, uid, report와 handoff(위 기록 및 check_log)를 포함한다. 첫 처리 위치와 Redis 소비 위치가 일치한 후 입력을 재개한다.
6. 자동 동기화 전환 전 엔코아 gitops_cutover.py의 enable 계획 검사에 실제 파드, 이전 Spark Deployment, 렌더링 결과와 위 증빙을 전달한다. 검사에 성공하면 표준 오류에 출력되는 CI_LIVE_ACTIVATION_SHA256을 검토하고 승인된 실행 ID와 함께 Jenkins의 보호된 CI 설정에 등록한다. 저장소, PR 매개변수, 테스트 출력에서 승인값을 가져오지 않는다. 이 값은 기동 명령이나 승인 자체가 아니다.
7. 오류 시 입력을 계속 차단하고 신규 판정기 종료를 확인한다. 새 기록이 없고 경계가 그대로인 경우에만 기존 체크포인트 복구를 검토한다. 쓰기가 발생했거나 불명확하면 양쪽 위치와 상태를 대조하기 전까지 Spark를 재시작하지 않는다.
