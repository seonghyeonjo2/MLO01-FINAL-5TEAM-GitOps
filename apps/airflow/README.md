# Airflow 이관 범위

2026-12-20 04:53 UTC 조회 기록과 엔코아 968c0e7을 기준으로 작성했다.
기존 default 네임스페이스의 Secret, airflow-shared PVC와 외부 ConfigMap이 필요하다.
운영 ConfigMap 5개를 읽기 전용으로 대조했다. 기존 Application 전환과 prune은 별도 작업이다.

| ConfigMap | 관리 범위 |
| --- | --- |
| airflow-config | worker-config.yaml에 기존 학습 출력 경로를 보존하고 학습 커밋만 교체 |
| airflow-executor | worker-config.yaml에 기존 7Gi 요청과 10Gi 상한, 볼륨 및 계정 설정 유지 |
| airflow-worker-release | worker-release.yaml에서 전체 커밋 및 digest 지정 |
| airflow-training | 외부 관리. 마감별 명세, 구매 전환 입력, 실험 ID와 재생 설정 유지 |
| airflow-dag | 외부 관리. 원본은 유지하며 #283 파일 3개 및 .airflowignore만 연결 |
| airflow-managed-dags | 엔코아에서 승인한 일반 DAG 3개를 dags/에서 생성 |

기존 DAG의 내용 해시와 일치하는 엔코아 소스는 common_model_retraining.py(7680cf5),
replay_automation.py(c000d9e), rustfs_d_backup_daily.py(968c0e7)이다.
추가 파일은 common_model_retraining_283_1218.py, replay_automation_283_1218.py,
training-worker-283.yaml이다. 일부 파일만으로 ConfigMap을 다시 만들지 않는다.

## 학습 이미지 교체 사전 검사

앱의 kustomization.yaml이 [교체 컴포넌트](../../migration/airflow-ml/kustomization.yaml)를
불러온다. 저장소 전체를 체크아웃하고 worker-release.yaml의 image와 gitCommit을 함께 갱신한다.
worker-config.yaml 단독 적용은 금지한다. 교체 전용 자리표시자가 들어 있다.
학습 이미지 태그의 전체 SHA와 gitCommit이 일치해야 하며 sha256 digest도 필수다.
교체 대상은 실행기 base 이미지와 base 및 airflow-config의 ML_TRAINING_GIT_COMMIT이다.

저장소 루트에서 Python 3, PyYAML, kubectl 내장 Kustomize로 검사한다.

```text
python -B migration/airflow-ml/test_release.py
kubectl kustomize apps/airflow
python -B migration/airflow-ml/verify.py <기준-ConfigMap-두개.yaml>
```

첫 명령은 실제 앱 복사본에서 가상 버전 교체와 복원 및 잘못된 입력을 시험한다.
마지막 명령에는 별도 보관한 11-3 기준 airflow-config와 airflow-executor 두 YAML 문서만 사용한다.
Secret이나 전체 클러스터 덤프를 넣지 않는다. 키 목록과 값별 SHA-256 앞 12자를 확인하고
렌더링 결과에서 교체 대상 외 필드가 보존됐는지 검사한다. 해시는 배포 승인에 사용하지 않는다.
검사기는 로컬 도구로 Jenkins나 Argo CD에서 자동 호출되지 않는다.

기존 출력 경로는 리허설용 경로다. 다음 재학습 전에 대상 경로와 실행 상태를 확인한다.
#283 별도 템플릿과 일 배치 이미지에는 이 컴포넌트가 적용되지 않는다.
이미 실행 중인 DAG의 버전 고정은 별도 확인이 필요하다.

Airflow는 Recreate로 교체되며 초기화 컨테이너에서 DB 마이그레이션을 수행한다.
실행 중인 배치와 재학습을 확인하기 전에는 동기화하지 않는다.

## 일 배치 제어 태스크

스케줄러의 executor 볼륨은 기존 학습용 pod_template_file.yaml과 별도 앱
airflow-task-release의 daily-task.yaml을 서로 다른 파일로 투영한다. 일 배치용 파일은
초기 이관을 위해 선택 사항이다. 이 파일이 준비될 때까지 일 배치 DAG를 전환하지 않는다.
[최초 이미지 등록과 교체 순서](../../migration/airflow-task/README.md)를 따른다.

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
| 출력 경로 | GitOps는 기존 리허설 하위 경로를 유지한다. 엔코아 기본 경로는 /opt/airflow/shared/retraining이다. 재학습 전 별도 확정이 필요하다 |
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
python -B migration/airflow-ml/test_alignment.py <엔코아_저장소_경로>
~~~
