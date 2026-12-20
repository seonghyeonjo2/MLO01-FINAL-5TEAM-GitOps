# Airflow 이관 범위

2026-12-20 04:53 UTC 조회 기록과 엔코아 968c0e7을 기준으로 작성했다.
기존 default 네임스페이스의 Secret, airflow-shared PVC와 아래 ConfigMap이 필요하다.
기존 Application은 OutOfSync / Healthy였다. 이 디렉터리로 전환하거나 기존 리소스를 prune하지 않는다.

| 외부 ConfigMap | 이관 전 확인할 내용 |
| --- | --- |
| airflow-config | ML_RETRAINING_OUTPUT_ROOT와 ML_TRAINING_GIT_COMMIT |
| airflow-training | 마감별 입력 명세, 구매 전환 입력, MLflow 실험 ID, 품질 검사 경로와 재생 설정 |
| airflow-dag | 기존 3개 DAG와 #283의 추가 파일 3개 및 .airflowignore 보존 |
| airflow-executor | pod_template_file.yaml의 학습 이미지, 커밋, 볼륨, 자원과 실행 계정 |

기존 DAG의 내용 해시와 일치하는 엔코아 소스는 common_model_retraining.py(7680cf5),
replay_automation.py(c000d9e), rustfs_d_backup_daily.py(968c0e7)이다.
추가 파일은 common_model_retraining_283_1218.py, replay_automation_283_1218.py,
training-worker-283.yaml이다. 일부 파일만으로 ConfigMap을 다시 만들지 않는다.

## 학습 이미지 교체 사전 검사

기본 앱은 worker-release.yaml에 학습 버전만 기록한다. 실제 실행기 교체는 아직 비활성 상태다.
[학습 이미지 교체 컴포넌트](../../migration/airflow-ml/kustomization.yaml)는
기존 airflow-config와 airflow-executor가 모두 있는 경우에만 사용한다.
학습 이미지 태그의 전체 SHA와 gitCommit이 일치해야 하며 sha256 digest도 필수다.
변경 대상은 실행기 base 이미지, 해당 컨테이너의 ML_TRAINING_GIT_COMMIT,
airflow-config의 ML_TRAINING_GIT_COMMIT 세 곳이다.

저장소 루트에서 Python 3, PyYAML, kubectl 내장 Kustomize로 로컬 검사한다.

```text
python -B migration/airflow-ml/test_release.py
python -B migration/airflow-ml/verify.py <로컬-ConfigMap-두개.yaml>
```

첫 명령은 합성 입력 시험이다. 두 번째는 별도 보관한 airflow-config와 airflow-executor의
두 YAML 문서를 읽는다. Secret이나 전체 클러스터 덤프를 넣지 않는다.
11-3 기록의 키 목록과 값별 SHA-256 앞 12자에 차이가 있으면 중단한다.
이 기록은 차이 확인용이며 배포 승인이나 무결성 보증에 사용할 수 없다.
입력이 일치하면 임시 디렉터리에 기본 앱과 두 ConfigMap을 함께 구성하고 컴포넌트를 적용해
세 필드 이외의 설정이 보존되는지 검사한다. kubectl kustomize만 사용하고 배포하지 않는다.

엔코아 968c0e7의 출력 경로와 실행기 템플릿은 11-3 기록과 달라 전환을 보류했다.
실제 두 ConfigMap 원본 검토와 실행 중인 작업 확인 후에만 배포 원본으로 편입한다.
DAG와 airflow-training은 계속 외부 관리한다. #283 별도 템플릿과 일 배치 이미지에는
이 컴포넌트가 적용되지 않는다. 이미 실행 중인 작업의 버전 고정도 별도 확인이 필요하다.

Airflow는 Recreate로 교체되며 초기화 컨테이너에서 DB 마이그레이션을 수행한다.
실행 중인 배치와 재학습을 확인하기 전에는 동기화하지 않는다.
