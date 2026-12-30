# 실시간 Kafka 판정기

이 디렉터리는 default 네임스페이스의 live-decision Deployment 하나만 관리한다.
초기 복제본은 0이다. 기존 live-spark-decision과 live-redis-consumer의 소유권은 가져오지 않는다.
최초 이미지는 Jenkins CI #79의 data06 게시 기록을 사용한다. 판정기 자체의 배포 성공 기록은 별도로 확인해야 한다.

- live-web-20261214-run에서 실행 ID와 두 토픽을 읽는다. nov-full-20261212-run에서는 보존 시간만 읽는다.
- LIVE_STATE_TOPIC은 실행 ID 앞에 live-judge-를 붙인 예정 이름이다. RUN_ID 뒤에 선언한다.
- CPU와 메모리는 최초 검토용 값이다. 전환 전 상태 복원에 필요한 메모리와 노드 여유를 확인한다.
- 로컬 렌더링은 저장소 루트에서 kubectl kustomize apps/live-decision으로 확인한다.

## 최초 전환 보류 조건

2026-12-30 조회 시 기존 Spark가 실행 중이었고 상태 토픽이 없었다.
정제 토픽의 여섯 파티션 모두 시작 위치가 0보다 크고 원본과 정제 끝 위치도 달랐다.
현재 live_decision.py의 handoff 함수는 이 조건에서 인계를 거부한다.
조회한 숫자를 시작 위치로 넣거나 토픽을 초기화하지 않는다.

전환 전에 데이터 담당자와 이력 유실 없이 상태를 복원할 방법을 확정한다.
전용 상태 토픽의 단일 파티션과 compact 정책, 복제 3과 최소 ISR 2, 하위 소비자의 read_committed,
Redis DB와 기존 소비 그룹, 처리 지연, 단일 판정기 소유권, 기존 Spark의 마지막 완료 경계를 검증한다.
이후 별도 승인으로 엔코아의 복제본 0 검사와 최초 인계 절차를 함께 변경한다.
현재 매니페스트에는 최초 인계 인자와 시작 오프셋을 저장하지 않는다.
