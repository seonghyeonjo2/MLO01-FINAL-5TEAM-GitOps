# 재생기와 일 배치의 다음 실행 설정

엔코아 infra;#338의 2531368 기준으로 로컬 대조했다. apps/replay와 apps/day-close는 각각 replay-template,
day-close-template ConfigMap 하나만 생성한다. job.yaml.txt는 job.yaml 키에 들어가는
입력이다. 파일을 직접 적용하지 않는다. 이미지 변경은 각 kustomization.yaml의
image 리터럴에서만 한다. 실행 ID, 날짜, 완료 파일, 오프셋과 체크포인트는 이관하지 않는다.

## 실행 정책

두 템플릿은 한 번에 파드 하나로 한 번만 완료하도록 구성한다. 자동 재시도와 서비스 계정 토큰 자동 마운트는 사용하지 않는다.
재생기는 실행 ID별 입력 파일을 읽기 전용으로 연결한다. 일 배치는 동일한 `delta-state` PVC를 `/state`에 연결하고
`quality` → `rank` → `publish` 순서로 실행한다. 로컬 검사는 단계 이름과 실제 실행 인자를 함께 대조한다.
ConfigMap 렌더링 성공만으로 클러스터 등록 여부나 현재 실행 ID, 외부 파일 상태를 판단할 수 없다.

## 로컬 검사

Python 3, PyYAML, kubectl을 사용한다. 마지막 명령은 신뢰하는 엔코아 로컬 체크아웃을 지정한다.

```text
python -B validation/job-templates/verify.py
python -B validation/job-templates/verify.py --inputs <공개설정.yaml> --run-id <승인된-실행-ID>
python -B validation/job-templates/test_templates.py <엔코아-저장소-경로> -v
```

두 번째 명령은 ConfigMap 이름별 data 사전만 입력받는다. pipeline-config의
KAFKA_BOOTSTRAP_SERVERS, redis-consumer-run과 nov-full-20261212-run 양쪽의
RUN_ID, ACTION_TOPIC, REFINED_TOPIC, DATA06_REPLAY_SPEED와 airflow-training의 REPLAY_RUN_ID를 사용한다.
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
| spark_publisher | 승인한 최종 명령에 --automatic, --online, --spark-publisher가 모두 있으면 JSON true. 생략 또는 false는 일반 게시이며 불리언 이외 값은 거부한다. |
| online_redis_secret | 온라인 게시 실행 계획이 참조하는 Redis Secret 이름 |
| configmaps | ConfigMap 이름을 키로 하고 키 이름 목록을 값으로 둔다. delta-storage를 검사하고 기존 버전 태그에서만 day-batch-redis-14e677942425도 확인한다. |
| secret_keys | Secret 이름별 키 이름 목록만 사용한다. team5-dockerhub, delta-rustfs-credentials와 온라인 Redis는 항상 확인한다. 일반 게시에는 fallback-publisher의 AWS_ACCESS_KEY_ID와 AWS_SECRET_ACCESS_KEY도 필요하다. |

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

## 11-73 실행 ID와 외부 설정 일치 조건

`--inputs`는 공개 필드만 모은 로컬 파일이다. 정상 입력은 아래 네 항목을 모두 포함한다.
`--run-id`에는 다음 실행에 승인된 ID를 전달한다. 이전 실행 ID를 자동 선택하지 않는다.

| 설정 | 필수 필드 | 대조 기준 |
| --- | --- | --- |
| redis-consumer-run | RUN_ID, ACTION_TOPIC, REFINED_TOPIC, DATA06_REPLAY_SPEED | 재생기에서 읽는 값 |
| nov-full-20261212-run | 위와 같은 네 키 | 컨슈머가 참조하는 값과 재생기 설정이 모두 일치 |
| airflow-training | REPLAY_RUN_ID | 승인 ID 및 양쪽 RUN_ID와 일치 |
| pipeline-config | KAFKA_BOOTSTRAP_SERVERS | GitOps redis-consumer 렌더링 결과와 호스트·포트 집합이 일치 |

ID는 영문 소문자·숫자로 시작하고 끝나며 중간에 하이픈을 쓸 수 있다. 최대 63자이며
`base`, `current`는 쓸 수 없다. 입력 YAML의 중복 키, 설정 누락, 게시용 Secret의 참조 누락,
일 배치 템플릿에 미리 고정한 실행 ID를 거부한다. 일 배치의 RUN_ID는 세 단계에서 모두
`day-close.team5.io/run-id` 파드 주석을 읽는다. 실행기가 새 Job을 구성할 때 주입한다.

`--evidence`에 앞 절의 외부 리소스 목록을 JSON으로 전달하면 엔코아
`gitops_cutover.py`의 `--job-evidence`에도 같은 파일을 사용할 수 있다.
증빙의 replay_run_id만 일치하고 실제 설정이 없으면 통과하지 않는다. GitOps 검사는
저장소의 컨슈머를, 전환 검사는 조회한 컨슈머를 기준으로 한다. Jenkins CD는 게시·복구 전에
대상 리소스 키를 다시 조회한다. Secret의 키 이름만 제공하고 값은 기록하지 않는다.

실행 ID 불일치나 누락된 외부 설정을 발견하면 전환을 보류한다. 확인할 항목은 승인할 다음 실행,
해당 입력 파일과 체크포인트, Kafka 연결, 게시 권한, 실행기의 템플릿 사용 여부다.
실행 중인 Job이나 이전 ID에 맞춰 GitOps 원본을 덮어쓰지 않는다.
