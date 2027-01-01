# 실시간 Redis 컨슈머

[배포 설정](deployment.yaml)은 default의 기존 `live-redis-consumer`를 대상으로 한다.
일반 재생용 `redis-consumer`와 실시간 판정기 `live-decision`은 별도 Deployment다.
[소유권 목록](../../migration/ownership/sources.yaml)에 경로를 등록해도 클러스터의 관리 주체는 바뀌지 않는다.
엔코아의 Application 정의, 허용 목록, 실행 코드 마운트 검증이 연결된 뒤에 이 디렉터리와 소유권 변경을 함께 병합한다.

## 실행 경로

- `live-web-20261214-run`에서 실행 ID, 원본·정제 토픽, 재생 속도와 초기 위치를 읽는다.
  `redis-consumer-run`의 공통 기본값보다 개별 환경변수 참조가 우선한다.
  보존 시간은 `nov-full-20261212-run`에서 가져온다.
- 최초 대조 시 실행 ID는 `live-web-20261214`, 정제 토픽은 `rec_behavior_live_clean`이었다.
  `--live-action-clock`으로 Redis DB 1을 사용한다. 연결 정보는 `frontend-env`의 `REDIS_URL`을 참조한다.
- `--redis-direct-offsets kafka`로 기존 소비자 그룹의 커밋 위치를 사용한다.
  인계 전후 같은 그룹의 파티션별 위치를 비교한다. 실행 ID나 그룹을 재설정하지 않는다.
- 외부 ConfigMap `live-history-append-cde0bc478547`의 `refined.py`가 컨테이너의
  `/opt/data06/refined.py`에 읽기 전용으로 연결된다. 이 경로에서는 이미지에 포함된 파일 대신
  ConfigMap의 파일이 보인다. 엔코아 소스 경로는 `data-pipeline/data06/refined.py`다.
  최초 대조한 ConfigMap 파일의 SHA-256은 `cde0bc4785478ea40d0ec0038d03913048f928844c6ba50e4a0d764a03885431`이다.
  이 저장소는 참조만 관리한다. 내용이 다른 이미지 파일로 교체하려면 먼저 실행 호환성을 검증한다.

## 로컬 검증

저장소 루트에서 `kubectl kustomize apps/live-redis-consumer`로 렌더링하고
`python -B validation/ownership/test_live_redis.py`로 소유권과 실행 설정을 검사한다.
이 검사는 실제 Kafka 소비 위치나 클러스터의 ConfigMap 내용을 조회하지 않는다.
