# 일 배치 제어 태스크 이미지 이관

대상은 replay_automation의 close_day 파드다. trigger_training과 재학습은 기존 학습
템플릿을 사용한다. 실제 Spark 일 배치 Job은 day-close-template에 남는다.
[최초 등록 도구](../scripts/airflow-task/seed.py)는 클러스터 조회, Job 생성, Git 쓰기나 이미지 게시를 수행하지 않는다.
seed.py는 로컬에 새 kustomization.yaml 파일 하나를 쓴다.

## 11-15 최초 등록 후보

- 원본 dev 커밋은 94cecdeb66cdd46999cf3f533b1cf46d5880d26e이다. PR #348에 일 배치 제어 이미지 구성이 포함됐다.
- Docker Hub 태그 조회로 확인한 OCI 인덱스와 linux/amd64 이미지의 org.opencontainers.image.revision 라벨을 대조했다.
- 최초 로컬 후보는 seonghyeonjo2/final-project:airflow-task-sha-94cecde@sha256:56ddd4792a9c458adfa3c95be67962b270863dc10aecd2e8fff56b4bd007395b 이다.
- 이 값은 레지스트리에서 확인해 템플릿에 반영했다. Jenkins 성공 증빙이나 배포 승인을 대신하지 않는다.
  main 반영 전 같은 빌드의 candidate.json, ci-success.json, airflow-task-release.json을 대조한다.
  후보 images.airflow-task의 targets는 [airflow-task-release]여야 한다. 성공 기록의
  services.airflow-task-release에서 build, commit, image, digest를 확인하고 일 배치 템플릿도 비교한다.
  기존 등록 파일이 있으면 seed.py를 다시 실행하지 않는다.

## 빈 저장소 최초 설정

1. 승인된 Jenkins 빌드에서 candidate.json과 원본 dev 커밋 전체 SHA를 확인한다.
   airflow-task가 포함된 후보와 게시된 digest를 대조한다. 스크립트는 승인이나
   레지스트리 게시를 증명하지 않는다. 임의의 digest나 ML 학습 이미지를 넣지 않는다.
2. 저장소 루트에서 Python 3, PyYAML, kubectl을 사용한다.

   ```text
   python -B scripts/airflow-task/seed.py <candidate.json 경로> --commit <40자리 dev SHA>
   kubectl kustomize apps/airflow-task-release
   ```

   생성 파일이 이미 있으면 중단한다. 생성 전에는 전용 앱을 등록하거나
   gitops-main.yaml 전체를 적용하지 않는다. 템플릿 원본은 단독 Pod로 적용하지 않는다.
3. 렌더링 결과는 airflow-task-release ConfigMap 하나다. data.image와 daily-task.yaml의
   base 이미지가 일치하는지 확인하고 생성한 kustomization.yaml을 GitOps main 반영 대상에 포함한다.
   기존 동일 이름의 Application과 수동 ConfigMap 소유권을 먼저 정리한다.
4. 재생·DAG 작업이 없는 전환 시간에 ConfigMap을 먼저 준비하고 스케줄러 볼륨을 전환한다.
   Airflow 본체는 Recreate이므로 이 최초 마운트 변경은 별도 승인이 필요하다.
   스케줄러 /opt/airflow/executor 아래 두 파일을 확인한다. 과거 대조본 c000d9e의
   replay_automation.py에는 daily-task.yaml 경로가 없다. 외부 airflow-dag의 다른 파일은
   보존하고 close_day가 이 경로를 선택하는 버전으로 맞춘 후 활성화한다.

## 이후 변경

엔코아 infra;#338의 Jenkins가 승인·잠금·유휴 조건을 확인한 뒤 전용 앱의 image 리터럴만
갱신한다. ConfigMap 반영과 스케줄러의 파일 투영을 확인한다. 실패 시 이전 정상 버전 및
기존 복구 정책을 따른다. 이미 생성된 파드는 변경하지 않는다. DAG 실행 단위로 이미지를
고정하는 기능은 없다. 태스크 템플릿 자체가 바뀌면 양쪽 저장소의 정의를 먼저 맞춘다.

## 오프라인 검사

```text
python -B validation/airflow-task/test_task.py <엔코아 infra;#338 로컬 경로> -v
python -B validation/airflow-ml/test_release.py
```

시험용 후보는 임시 폴더에서만 사용한다. 앱 경로, 초기 설정 거절, 이미지 교체와 복원,
템플릿 변조, ML과 일 배치 파일 분리, 스케줄러 파일 반영 지연과 실패를 점검한다.
