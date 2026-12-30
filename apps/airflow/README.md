# Airflow 이관 범위

2026-12-20 04:53 UTC 조회 기록과 엔코아 968c0e7을 기준으로 작성했다.
기존 default 네임스페이스의 Secret, airflow-shared PVC와 외부 ConfigMap이 필요하다.
운영 ConfigMap 5개를 읽기 전용으로 대조했다. 기존 Application 전환과 prune은 별도 작업이다.

| ConfigMap | 관리 범위 |
| --- | --- |
| airflow-config | 일반 학습 출력 루트를 고정하고 학습 이미지 교체 시 커밋만 변경 |
| airflow-executor | worker-config.yaml에 기존 7Gi 요청과 10Gi 상한, 볼륨 및 계정 설정 유지 |
| airflow-worker-release | worker-release.yaml에서 전체 커밋 및 digest 지정 |
| airflow-training | 외부 관리. 마감별 명세, 구매 전환 입력, 실험 ID와 재생 설정 유지 |
| airflow-dag | 외부 관리. 원본은 유지하며 #283 파일 3개 및 .airflowignore만 연결 |
| airflow-managed-dags | 엔코아에서 승인한 일반 DAG 3개를 dags/에서 생성 |

기존 DAG의 내용 해시와 일치하는 엔코아 소스는 common_model_retraining.py(7680cf5),
replay_automation.py(c000d9e), rustfs_d_backup_daily.py(968c0e7)이다.
추가 파일은 common_model_retraining_283_1218.py, replay_automation_283_1218.py,
training-worker-283.yaml이다. 일부 파일만으로 ConfigMap을 다시 만들지 않는다.

## 11-72 전환 전 확인 순서

11-68 점검 당시 공통 재학습과 재생 자동화 DAG, 실행기, 학습 출력 경로가 배포 원본과 달랐다.
당시 Airflow Application에 남은 패치 6개와 #279 시험 설정은 담당자 확인 전까지 유지한다.
아래 확인은 로컬 비교이며 실제 전환과 작업 재시작은 별도 승인 대상이다.

1. 검토할 엔코아 커밋과 일반 DAG 세 파일을 대조한다. 본체와 학습 파드는 외부
   `airflow-dag`의 #283 파일 네 개와 일반 DAG를 함께 읽는다. 일 배치 제어 파드에는
   `replay_automation.py`만 연결한다. #279는 아래의 기존 시험 조합만 유지한다. 신규 네임스페이스나 권한은 만들지 않는다.
2. 기본 실행기는 `airflow-executor/pod_template_file.yaml`의 학습 이미지를 쓴다.
   `airflow-worker-release`의 digest와 전체 커밋을 학습 파드와 대조한다.
   `close_day`는 별도 `airflow-task-release/daily-task.yaml`을 쓴다.
   스케줄러의 선택적 마운트는 최초 준비용이다. 실제 ConfigMap 등록과 이 두 경로의 검증이 끝나야 전환할 수 있다.
3. 기존 리허설의 재시도와 #283 작업 종료를 확인한 뒤 일반 출력 경로를 대조한다.
   실행기에서 DAG 볼륨 외의 이미지·환경변수·PVC 차이는 별도 검토한다. 기존 결과는 이동하지 않는다.
4. 아래 실행별 설정 검사로 외부 `airflow-training`을 확인한다. 재생 ID, 첫 UTC 마감, 재생 시간 간격은
   매 실행에 맞춰 함께 준비한다. 재생기와 일 배치에서 쓰는 실행 ID는 소문자 영문·숫자·하이픈으로 구성한 1~63자이며
   양끝 하이픈과 예약어 `base`, `current`는 허용하지 않는다. 학습 설정에서 실행기 종류나 템플릿 경로를
   덮어쓰거나 다중 네임스페이스를 지정하면 전환을 보류한다. 누락을 기본값으로 채우거나 실행별 값을 이 저장소에 기록하지 않는다.

```text
python -B validation/airflow-ml/test_alignment.py <엔코아_저장소_경로>
python -B validation/airflow-ml/check_runtime.py <엔코아_저장소_경로> < selected-fields.json
```

## 11-86 시험 설정 보존

- #279의 `trial-279-dag-source`, `trial-279-templates`와 스케줄러의
  `/opt/ml279/templates` 마운트, 다중 네임스페이스 환경변수는 시험 담당자가 관리한다.
  스케줄러만 `default,ml-trial-279`를 감시하며 기본 실행은 `metadata.namespace`를 사용한다.
  기존 대상 네임스페이스의 RoleBinding을 전환 전에 확인한다. 공용 워커와 일 배치에는 시험 마운트를 추가하지 않는다.
  `trial-279-dag-source`의 `saved_recommendation_review_trial_279.py`, `trial_dag.py`와
  `trial-279-templates`의 `apply.yaml`, `register.yaml`, `work.yaml`만 읽는다.
  두 외부 ConfigMap의 누락, 기존 전체 마운트의 예상 외 파일 또는 설정 변조가 있으면 중단한다.
  과거 리허설 출력 폴더를 새 실행의 기본값으로 사용하지 않는다. 기존 PVC의 파일을 그대로 두고
  작업 종료 및 공용 출력 루트 전환을 승인한 후에만 동기화한다.
- #283의 외부 파일 네 개는 공용 학습 이미지 교체 대상에서 제외한다. 특히
  `training-worker-283.yaml`을 공용 `airflow-worker-release` 값으로 바꾸지 않는다.
  `test_alignment.py`는 이전 전체 마운트와 파일별 투영, 외부 파일 누락, 잘못된 네임스페이스를 검사한다.
  외부 파일 누락과 시험 참조를 검사하며 실제 파일 내용이나 실행 상태는 검증하지 않는다.
- `verify.py`는 학습 이미지 교체 시 스케줄러의 실행기 경로, 학습·일 배치 템플릿 연결,
  환경변수 원본과 우선순위, 외부 DAG 경로를 검사한다. 과거 ConfigMap 두 개만으로는
  운영 스케줄러의 마운트와 환경변수를 확인할 수 없으므로 전환 전 별도 대조가 필요하다.

## 학습 이미지 교체 사전 검사

앱의 kustomization.yaml이 [교체 컴포넌트](components/airflow-ml/kustomization.yaml)를
불러온다. 저장소 전체를 체크아웃하고 worker-release.yaml의 image와 gitCommit을 함께 갱신한다.
worker-config.yaml 단독 적용은 금지한다. 교체 전용 자리표시자가 들어 있다.
학습 이미지 태그의 전체 SHA와 gitCommit이 일치해야 하며 sha256 digest도 필수다.
교체 대상은 실행기 base 이미지와 base 및 airflow-config의 ML_TRAINING_GIT_COMMIT이다.

저장소 루트에서 Python 3, PyYAML, kubectl 내장 Kustomize로 검사한다.

```text
python -B validation/airflow-ml/test_release.py
kubectl kustomize apps/airflow
python -B validation/airflow-ml/verify.py <기준-ConfigMap-두개.yaml> --compare-cutover
```

첫 명령은 실제 앱 복사본에서 가상 버전 교체와 복원 및 잘못된 입력을 시험한다.
마지막 명령에는 별도 보관한 11-3 기준 airflow-config와 airflow-executor 두 YAML 문서만 사용한다.
Secret이나 전체 클러스터 덤프를 넣지 않는다. 키 목록과 값별 SHA-256 앞 12자를 확인하고
기존 리허설 루트에서 일반 루트로 바뀌는 것과 DAG 볼륨 전환을 별도로 대조한다. 해시는 배포 승인에 사용하지 않는다.
검사기는 로컬 도구로 Jenkins나 Argo CD에서 자동 호출되지 않는다.

기존 리허설 출력 경로의 전환 조건은 아래 11-16-6을 따른다.
#283 별도 템플릿과 일 배치 이미지에는 이 컴포넌트가 적용되지 않는다.
이미 실행 중인 DAG의 버전 고정은 별도 확인이 필요하다.

Airflow는 Recreate로 교체되며 초기화 컨테이너에서 DB 마이그레이션을 수행한다.
실행 중인 배치와 재학습을 확인하기 전에는 동기화하지 않는다.

## 일 배치 제어 태스크

스케줄러의 executor 볼륨은 기존 학습용 pod_template_file.yaml과 별도 앱
airflow-task-release의 daily-task.yaml을 서로 다른 파일로 투영한다. 일 배치용 파일은
초기 이관을 위해 선택 사항이다. 이 파일이 준비될 때까지 일 배치 DAG를 전환하지 않는다.
[최초 이미지 등록과 교체 순서](../../docs/airflow-task.md)를 따른다.

## 11-16-4 배포 전 대조

2026-12-20 17:56 KST 저장 기록과 GitOps ea8158b의 로컬 렌더링을 비교했다.
엔코아 053aa8d의 Airflow 경로는 로컬 origin/dev 94cecde와 동일했다.
이 시점의 Argo CD airflow 앱은 dev의 infra/srcs/kubernetes/airflow를 추적했고
OutOfSync / Healthy였다. 저장 기록에 남은 패치 6개의 내용과 현재 운영 상태는 확인하지 않았다.

| 대상 | 대조 결과 |
| --- | --- |
| Airflow 본체 | migrate, api, scheduler, dag-processor 모두 airflow-control-sha-27e1cbd이며 저장한 파드의 digest와 일치 |
| ConfigMap | airflow-config 9개, airflow-control-config 11개, airflow-executor 1개, airflow-worker-release 2개의 저장 지문 일치 |
| 학습 워커 | ml-train-sha-058ed6f…와 digest 6597e3c634f8…가 실행기와 릴리스에서 일치. 전체 커밋은 worker-release.yaml 참조 |
| 출력 경로 | 당시 GitOps에는 리허설 하위 경로가 있었다. 11-16-6에서 일반 실행 루트로 변경했다 |
| 메모리 | 학습 요청은 모두 7Gi다. GitOps와 저장 기록에는 상한 10Gi가 있고 엔코아 기본 템플릿에는 상한이 없다 |
| 스케줄러 볼륨 | 저장 지문은 airflow-executor 단일 ConfigMap과 일치한다. GitOps의 두 템플릿 투영 및 airflow-task-sha-94cecde 사용은 미확인 |

DAG는 위 17:56 자료에 내용이 없어서 기존 04:53 UTC 대조 기록에 명시된 커밋으로 비교했다.
아래 값은 소스 파일의 SHA-256 앞 12자리다. 실행 중인 DAG의 최신 해시를 뜻하지 않는다.

| DAG 파일 | 기존 기록의 소스 | 엔코아 94cecde | 차이 |
| --- | --- | --- | --- |
| common_model_retraining.py | 67bd638abaf9 | 0f8c06d08832 | 이미지 교체 중 request 대기 및 등록 재시도 정책 |
| replay_automation.py | c872ea78d4dd | 779248294f45 | close_day 전용 템플릿 및 교체 중 마감 예약 건너뛰기 |
| rustfs_d_backup_daily.py | fc89a5648a08 | fc89a5648a08 | 동일. 별도 백업 이미지 사용 |

GitOps에서 관리하지 않는 airflow-dag와 airflow-training은 앱 동기화만으로 갱신되지 않는다.
전환 전 아래 사항을 확인한다.

1. 기존 실행과 대기 태스크, #283 별도 DAG 및 학습 템플릿, .airflowignore와 학습 입력·출력 설정을 대조한다.
2. Recreate가 가능한 시점에 일 배치용 ConfigMap과 스케줄러 볼륨을 준비하고, 두 템플릿 경로와 이미지 digest를 확인한다.
3. 전환 시 airflow-managed-dags를 먼저 준비한다. 일 배치 템플릿과 본체·학습 파드의 dags 볼륨을 함께 확인한다. #283 전용 템플릿은 수정하지 않는다. DAG 파싱과 태스크별 이미지 선택을 확인하기 전에는 학습 이미지 자동 교체를 진행하지 않는다.

전환 후 일반 DAG는 엔코아 dev의 airflow/dags에서 수정한다. Jenkins가 승인된 세 파일을
묶음으로 반영하므로 이 폴더를 따로 편집하지 않는다. 파일명은 고정하며 추가·삭제는 별도 검토한다.
같은 이름의 ConfigMap을 쓰므로 이후 코드 변경만으로 Deployment를 다시 만들지 않는다.
스케줄러와 DAG 처리기의 파일 해시 일치와 실제 DAG 파싱 성공은 별도로 확인한다.

저장소 루트에서 아래 검사를 실행한다. 로컬 kubectl kustomize와 Python AST를 사용하며
DAG를 실행하지 않는다. 외부 ConfigMap 실물, 학습 파드 기동, 운영 동기화는 검사 범위 밖이다.

~~~text
python -B validation/airflow-ml/test_alignment.py <엔코아_저장소_경로>
~~~


## 11-16-6 학습 출력과 실행별 설정

GitOps의 일반 실행 기준은 airflow-shared PVC의 /opt/airflow/shared/retraining이다.
기존 방식에서 엔코아 `mlops/replay_training.py`는 이 경로 바로 아래의 `<run_id>/incoming/common-request.json`을
찾아 replay_run_id와 cutoff_utc가 일치하는 요청 하나와 같은 폴더의 sources.json을 읽는다.
재생 전체의 REPLAY_RUN_ID와 각 마감의 학습 run_id를 구분한다. 기존 결과를 옮기거나 복사하지 않는다.

| 관리 주체 | 설정과 변경 시점 |
| --- | --- |
| GitOps airflow-config | ML_RETRAINING_OUTPUT_ROOT는 일반 루트로 고정한다. ML_TRAINING_GIT_COMMIT은 승인한 학습 이미지에서 생성한다. |
| 외부 airflow-training | 재생 시작 전에 REPLAY_RUN_ID, REPLAY_FIRST_CUTOFF_UTC, REPLAY_INTERVAL_HOURS를 함께 준비한다. ML_REQUIRE_CUTOFF_MANIFESTS는 1이고 MLFLOW_EXPERIMENT_ID도 필요하다. |
| ML 입력 담당 | 마감별 명세는 실행별로 준비한다. 고정 입력을 쓰는 경우에만 ML_RECOMMENDATION_INPUT_MANIFEST와 ML_RECOMMENDATION_INPUT_SHA256, ML_CONVERSION_RUN_SPEC과 ML_CONVERSION_SPEC_SHA256을 각각 쌍으로 설정한다. 빈 값 두 개는 미설정과 다르다. |

### 11-111 재학습 자료 목록 선택

`airflow-training`은 실행 담당자가 관리하는 외부 ConfigMap이다. 스케줄러, DAG 처리기와 학습 파드는
기존 `envFrom`으로 읽는다. 아래 세 키는 배포 YAML, 컨테이너의 직접 환경변수, Secret에 넣지 않는다.
일 배치 제어 태스크는 기존 재생 환경변수 세 개만 참조한다.

| 방식 | 선택한 설정 검사에 포함할 키 |
| --- | --- |
| 기존 요청 파일 | 목록 관련 키 세 개를 모두 생략한다. |
| 갱신 가능한 목록 | `ML_REPLAY_MATERIALS_PATH`에 목록 경로와 `ML_REPLAY_MATERIALS_SHA256_PATH`에 별도 체크섬 파일 경로를 지정한다. |
| 고정 목록 | `ML_REPLAY_MATERIALS_PATH`와 `ML_REPLAY_MATERIALS_SHA256`을 지정한다. 해시는 소문자 16진수 64자리다. |

- 빈 키, 불완전한 쌍, 두 체크섬 방식의 동시 사용은 허용하지 않는다. 선택한 키는 검사 입력에서 빈 값까지 그대로 보존한다.
- 목록을 쓰는 경우 첫 마감은 `2019-11-27T00:00:00Z`, 간격은 6시간이다. 기존 요청 방식에는 이 일정 제한을 추가하지 않는다.
- 기본적으로 `/opt/airflow/shared/retraining` 아래의 정규화된 절대 경로를 쓴다. 기존 고정 입력 두 개를 모두 지정하면 출력 루트와 두 입력의 공통 경로까지 허용하되 `/opt/airflow/shared` 안으로 제한한다.
- 학습 이미지가 목록 방식을 지원하는지 먼저 확인한다. 파일 방식에서는 모델 변경 전에 기존 체크섬 파일을 회수하고, 검토한 목록을 원자적으로 교체한 뒤 목록의 소문자 SHA-256 값을 담은 체크섬 파일을 마지막에 게시한다.
- 로컬 검사는 설정만 판정한다. 파일 준비 여부와 내용 일치는 실행 시 학습 코드가 확인한다. 배포 과정에서 자료를 생성하거나 재학습을 시작하지 않는다.

### 전환 조건

1. 기존 리허설의 실행·대기·재시도와 #283 전용 워커가 기존 루트를 계속 쓰는지 확인한다.
   남아 있거나 확인할 수 없으면 GitOps main 반영을 보류한다. 새 루트에서 기존 하위 경로를 자동 탐색하지 않는다.
2. 다음 마감의 입력 두 파일과 PVC 접근 권한을 확인한다. 외부 airflow-training과 뒤에서 주입되는 Secret이
   관리 필드를 덮어쓰지 않아야 한다. Secret 값이나 실환경 덤프는 저장소에 넣지 않는다.
3. envFrom으로 읽는 값은 실행 중인 프로세스에 자동 갱신되지 않는다. 승인된 유휴 시간에만
   본체와 새 태스크의 설정 일치를 확인하고 재생을 시작한다. 복구 시 기존 루트와 해당 실행 설정을 함께 대조한다.

선택한 비밀 아닌 환경변수의 JSON 객체만 표준 입력으로 전달한다. 전체 ConfigMap 문서나 Secret을 전달하지 않는다.
로컬 검사기는 엔코아의 ReplaySchedule을 사용한다. 명세 파일의 실제 해시, PVC 내용, 실행 중인 작업,
운영 환경변수는 확인하지 않는다. Jenkins CD는 엔코아의 `policy_checks.py`에서 같은 조건을 독립적으로 검사한다.

~~~text
python -B validation/airflow-ml/check_runtime.py <엔코아_저장소_경로> < selected-fields.json
~~~

## #329 월말 원천 수집 선택 절차

기본 동작은 기존 입력을 사용하는 #514 방식이다. #525와 인프라 변경을 포함한 ML 이미지를 검증한 뒤에만 수집 경로를 사용한다. RUN은 실제 REPLAY_RUN_ID로 치환한다.

1. 11/01 00시 UTC부터 12/01 00시 UTC 직전까지 공식 2% 표본의 같은 실행 ID를 유지한다. 예측 발행과 bronze_feedback 적재를 처음부터 확인한다. 다른 실행을 합치거나 ID를 변경하지 않는다.
2. 추천 요청 생성기의 기존 입력·인증·발행 옵션을 유지한다. --run-id RUN과 --retraining-root /opt/airflow/shared/retraining을 사용한다. 생성기에서도 동일 PVC를 마운트해야 한다. 이 모드에서는 --output-jsonl과 --summary-output을 추가하지 않는다. requests/RUN 디렉터리를 최초 한 번 생성하며 기존 기록은 덮어쓰지 않는다. 이미 있으면 중단하고 원인을 확인한다.
3. 엔코아 data-pipeline/docs/collect329.md를 따라 plans/RUN.json을 준비한다. responses와 summary는 각각 /opt/airflow/shared/retraining/requests/RUN/responses.jsonl 및 같은 폴더의 summary.json으로 지정한다. 월말 완료 기록, 원본 파티션 범위, 고정된 Delta 버전 또는 해시 검증 Parquet, 관심 배치, 표본 manifest 및 4개 감사 기록이 필요하다. 실제 키는 계획에 기록하지 않는다.
4. 기존 자동 게시 설정(ML_REPLAY_AUTO_EXPORT=1, ML_REQUIRE_CUTOFF_MANIFESTS=1, 실행별 카탈로그와 목록·체크섬 경로)에 외부 airflow-training의 ML_REPLAY_COLLECT_CONFIG=/opt/airflow/shared/retraining/plans/RUN.json을 추가한다. 워커와 스케줄러에 동일한 값을 제공한다. 하드링크와 충분한 공간을 지원하는 PVC에서 input/RUN, prepared/RUN, exports/RUN과 정책·목록 경로를 먼저 준비한다.
5. close_day 이후 월말 마감과 재개를 확인한 export_retraining만 input/RUN에 추가로 쓴다. 수집 결과 collection.json과 exports/RUN/data.json.sha256을 확인한다. 실패하면 후속 refresh_materials와 학습을 진행하지 않는다. 이 설정은 재생이나 외부 서비스 실행을 시작하지 않는다.

### #529 신규 재생의 학습·평가 입력 분리

기존 #279·#283 시험과 전체 월간 수집에서는 `TRAINING_SOURCE`를 추가하지 않는다.
아래 값은 신규 재생 전용 외부 `airflow-training`의 설정 예시다. RUN은 새 재생 ID로 모두 치환한다.
기존 실행의 설정을 덮어쓰거나 이 예시로 ConfigMap 전체를 교체하지 않는다.

```yaml
REPLAY_RUN_ID: "RUN"
REPLAY_FIRST_CUTOFF_UTC: "2019-11-27T00:00:00Z"
REPLAY_INTERVAL_HOURS: "6"
ML_REQUIRE_CUTOFF_MANIFESTS: "1"
ML_REPLAY_AUTO_EXPORT: "1"
ML_REPLAY_COLLECT_CONFIG: /opt/airflow/shared/retraining/plans/RUN.json
ML_REPLAY_CATALOG_ROOT: /opt/airflow/shared/retraining/exports/RUN
ML_REPLAY_MATERIALS_PATH: /opt/airflow/shared/retraining/exports/RUN/_ml/RUN/HH/materials.json
ML_REPLAY_MATERIALS_SHA256_PATH: /opt/airflow/shared/retraining/exports/RUN/_ml/RUN/HH/materials.json.sha256
TRAINING_SOURCE: /opt/airflow/shared/retraining/input/nov-full-20261212
```

- 기존 실험 ID 등 필수 설정을 포함해 위의 `check_runtime.py`로 검사한다. HH는 마감별 선택을 위한 표기다.
- 계획 파일은 `{"replay_run_id":"RUN","start":"2019-11-26T23:50:00Z","auto_plan":true}` 형식으로 준비한다.
  이전 학습 입력과 신규 평가 입력은 서로 다른 실행 ID를 사용한다. 이전 학습 폴더는 게시 태스크에서 읽기 전용이다.
- `ML_EXPECTED_TRAINING_SOURCE`와 `ML_EXPECTED_COLLECT_CONFIG`는 DAG가 설정한다. 외부 설정에 지정하지 않는다.
- 적용 전에 제어부와 ML 워커 이미지의 호환성 및 게시 digest, PVC 경로와 권한, 실행 중인 작업 유무를 확인한다.
  DAG 사본을 갱신해도 외부 설정과 이미지가 자동으로 바뀌지는 않는다.
