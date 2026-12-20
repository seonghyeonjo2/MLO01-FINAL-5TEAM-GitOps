# 재생기와 일 배치의 다음 실행 설정

엔코아 infra;#338의 a86b089 기준이다. apps/replay와 apps/day-close는 각각 replay-template,
day-close-template ConfigMap 하나만 생성한다. job.yaml.txt는 job.yaml 키에 들어가는
입력이다. 파일을 직접 적용하지 않는다. 이미지 변경은 각 kustomization.yaml의
image 리터럴에서만 한다. 실행 ID, 날짜, 완료 파일, 오프셋과 체크포인트는 이관하지 않는다.

## 로컬 검사

Python 3, PyYAML, kubectl을 사용한다. 마지막 명령은 신뢰하는 엔코아 로컬 체크아웃을 지정한다.

```text
python -B migration/job-templates/verify.py
python -B migration/job-templates/verify.py --inputs <공개설정.yaml> --run-id <승인된-실행-ID>
python -B migration/job-templates/test_templates.py <엔코아-저장소-경로> -v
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
