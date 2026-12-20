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

worker-release.yaml은 확인된 학습 이미지와 커밋을 기록한다. 이 파일만 바꿔도
기존 실행기 템플릿에는 전파되지 않는다. 실제 전환 전에 기존 실행기와 입력 설정을
대조하고 엔코아 airflow/kustomization.yaml의 replacements를 함께 이관한다.
학습 이미지의 전체 SHA와 airflow-config 및 실행기 ML_TRAINING_GIT_COMMIT이
일치해야 한다. 일 배치 전용 이미지와 실행기 템플릿은 별도 확인이 필요하다.

Airflow는 Recreate로 교체되며 초기화 컨테이너에서 DB 마이그레이션을 수행한다.
실행 중인 배치와 재학습을 확인하기 전에는 동기화하지 않는다.
