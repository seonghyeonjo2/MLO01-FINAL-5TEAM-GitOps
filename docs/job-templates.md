# 재생기와 일 배치의 다음 실행 설정

엔코아 infra;#338의 2531368 기준으로 로컬 대조했다. apps/replay와 apps/day-close는 각각 replay-template,
day-close-template ConfigMap 하나만 생성한다. job.yaml.txt는 job.yaml 키에 들어가는
입력이다. 파일을 직접 적용하지 않는다. 이미지 변경은 각 kustomization.yaml의
image 리터럴에서만 한다. 실행 ID, 날짜, 완료 파일, 오프셋과 체크포인트는 이관하지 않는다.

## 로컬 검사

Python 3, PyYAML, kubectl을 사용한다. 마지막 명령은 신뢰하는 엔코아 로컬 체크아웃을 지정한다.

```text
python -B validation/job-templates/verify.py
python -B validation/job-templates/verify.py --inputs <공개설정.yaml> --run-id <승인된-실행-ID>
python -B validation/job-templates/test_templates.py <엔코아-저장소-경로> -v
```

두 번째 명령은 ConfigMap 이름별 data 사전만 입력받는다. pipeline-config의
KAFKA_BOOTSTRAP_SERVERS, redis-consumer-run과 nov-full-20261212-run 양쪽의
RUN_ID, ACTION_TOPIC, REFINED_TOPIC, DATA06_REPLAY_SPEED만 사용한다.
입력 파일과 Secret은 커밋하지 않는다. 이 검사는 별도 로컬 절차이며 실행기에 내장되지 않았다.

## 로컬 검사 범위

엔코아의 gitops_main.update로 임시 폴더의 이미지 두 종류를 각각 바꾸고 원래 값으로 복원한다.
각 단계에서 kubectl kustomize로 템플릿을 렌더링한다. rollout.inspect_app의 ConfigMap 조회와
일 배치 실행기의 Kubernetes 조회에는 로컬 응답을 제공한다. Jenkins와 Argo CD 서버는 호출하지 않는다.
재생기는 producer 한 개를 사용한다. 일 배치는 quality와 rank를 초기화 컨테이너로 실행한 뒤
publish를 실행한다. 실제 일 배치 실행기는 별도 승인된 로컬 배치 템플릿에 이미지를 적용해
wait-for-processing과 interest를 포함한 다섯 단계를 구성한다.

이관 범위는 다음 실행용 이미지와 템플릿이다. 새 Job을 시작하거나 완료된 날짜를 다시 실행하지 않는다.
기존 날짜와 재시도는 저장된 Job 이미지를 유지한다. 이전 시도 기록이 없으면 재시도를 차단한다.

## 전환 전 확인

- default 조회 당시 두 템플릿과 pipeline-config가 없었다. 공통 설정은 별도 관리한다.
  두 재생 설정의 토픽과 속도는 같았지만 RUN_ID는 달랐다. 마지막으로 비교한 11월 30일
  일 배치의 ID는 nov-full 쪽과 일치했다. 다음 실행 ID는 별도 승인 전까지 정하지 않는다.
- replay/start.py는 redis-consumer-run을 참조하며 기존 event-replay Job을 교체하지 않는다.
  완료된 event-replay와 별도 nov-full Job 이력이 있다. nov-full 실행의 입력 검사 및
  코드 마운트는 기본 템플릿에 없다. 같은 digest만으로 재생 동등성을 보장하지 않는다.
- mlops/deploy/day-close-286/boundary_runner.py의 --release-template 경로는 새 날짜에만
  ConfigMap 이미지를 읽는다. Airflow SSH 호출 측 DAY_CLOSE_RELEASE_TEMPLATE 활성 여부는 미확인이다.
  실행기에서 wait-for-processing과 interest가 추가된다. 과거 일 배치 코드 마운트는 별도 확인한다.
- 이전 시도에 태그와 digest가 함께 있으면 그 이미지를 유지한다. 조회한 과거 Job처럼
  docker.io 경로에 digest만 있는 경우 해당 실행기 검증이 거절한다. 새 이미지로 임의 재시도하지 않는다.
  실행기 호환성을 확인한 뒤 기존 실행 기록, 처리 위치와 완료 파일을 검토한다.

공용 Job 생성, 과거 실행 재시도, 재생 시작과 운영 동기화는 이 로컬 검사에 포함하지 않는다.


## 11-16-8 재생기·일 배치 외부 리소스 대조

기존 입력 검사에 다음 옵션을 더하면 로컬에 준비된 외부 리소스 목록까지 검사한다.
실제 클러스터나 SSH 서버에는 접속하지 않는다. --evidence를 생략하면 외부 리소스는 미확인이다.

~~~text
python -B validation/job-templates/verify.py --inputs <공개설정.yaml> --run-id <승인된-실행-ID> --evidence <로컬-목록.yaml>
~~~

| 로컬 목록 항목 | 확인할 내용 |
| --- | --- |
| replay_run_id | airflow-training의 REPLAY_RUN_ID. 두 재생 설정 및 승인된 ID와 일치해야 한다. |
| release_template | 제어 서버에서 조립한 최종 명령에 --release-template이 한 번 포함되는지 확인한 불리언 값. DAY_CLOSE_RELEASE_TEMPLATE=true 또는 기존 실행 계획에서 지정한다. |
| delta_state_phase, workload_path | delta-state PVC의 Bound 상태와 releases/<실행 ID>/workload.parquet 상대 경로 |
| online_redis_secret | 온라인 게시 실행 계획이 참조하는 Redis Secret 이름 |
| configmaps | ConfigMap 이름을 키로 하고 키 이름 목록을 값으로 둔다. delta-storage를 검사하고 기존 버전 태그에서만 day-batch-redis-14e677942425도 확인한다. |
| secret_keys | Secret 이름별 키 이름 목록만 사용한다. team5-dockerhub, delta-rustfs-credentials, fallback-publisher와 온라인 Redis를 검사한다. |

재생 속도는 현 템플릿의 기본 보존 시간 10,800초를 속도로 나눈 값이 600초보다 커야 한다.
행동 토픽과 정제 토픽은 구분한다. 시험에서는 엔코아 replay_policy의 판정과 대조한다.

GitOps 매니페스트는 delta-storage의 DATA06_SILVER_DELTA_URI와 fallback-publisher를 참조한다.
#286 실행기는 Silver 경로를 인자로 대체하고 Spark 게시 모드에서는 fallback-publisher를 제외한다.
배포 원본과 실행기의 참조를 합쳐 검사한다. 새 일 배치는 엔코아의 변경된 #286 실행기와 --release-template을 함께 사용한다.
daily-batch-sha 태그와 digest가 고정된 신규 Job은 다섯 단계에서 batch-code 마운트를 제거한다.
대기 단계에서 /opt/data09/day-close.sha256으로 run.py, boundary_coverage.py, boundary_evidence.py,
boundary_publish.py, online_commit.py와 /opt/data06/online_features/daily_interest.py를 검사한다.
검사 목록이 없는 과거 SHA 이미지는 실행이 차단되므로 새로 빌드하고 검증한 이미지로 전환해야 한다.

현재 daily-batch-v1은 기존 코드 ConfigMap이 필요하다. 재시도는 직전 Job의 이미지와 코드 공급 방식을
유지하므로 기존 실행이 끝나기 전에는 해당 ConfigMap을 삭제하지 않는다. day-close-template과
delta-storage는 계속 필요하다. 이미지 변경만으로 기존 실행기의 코드는 바뀌지 않는다.

로컬 목록은 운영 증빙을 대신하지 않는다. 실제 입력 파일 내용, ConfigMap 코드 해시, PVC 접근 권한,
제어 서버의 실행 옵션 및 실행 ID는 전환 전에 별도로 확인한다. 원본 리소스 덤프와 비밀값은 넣지 않는다.
