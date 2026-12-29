# MLO01-FINAL-5TEAM-GitOps
MLO01 FINAL 5TEAM의 Kubernetes 배포 전용 GitOps 저장소입니다. Jenkins CI에서 검증한 컨테이너 이미지 버전과 Kubernetes 매니페스트를 관리하고 Argo CD를 통해 배포합니다.

## 디렉터리 구성

- `apps/`에는 Argo CD가 읽는 서비스별 배포 원본을 둔다. Airflow의 ML 교체 설정은 [앱 내부 컴포넌트](apps/airflow/components/airflow-ml/kustomization.yaml)로 관리한다.
- [소유권 목록](migration/ownership/sources.yaml)은 엔코아 Jenkins CI와 CD가 직접 읽는 고정 경로다. 설정 검토 잡은 `apps/`와 `migration/`만 가져온다.
- `validation/`에는 로컬 검사 코드와 비교용 기준 데이터를 둔다. 검증 코드는 앱 렌더링에 필요하지 않다.
- `scripts/airflow-task/`에는 최초 등록 도구와 입력 템플릿을 둔다. 이미 등록된 이미지에는 실행하지 않는다.
- [Airflow 태스크 최초 등록](docs/airflow-task.md)과 [재생기·일 배치 템플릿](docs/job-templates.md)의 절차는 `docs/`에서 관리한다.

## 배포 원본 및 ConfigMap 소유 범위

전환 후 main의 apps가 배포 설정 원본이다. migration/ownership/sources.yaml에서 앱 경로와
관리할 ConfigMap을 지정한다. 경로를 바꿀 때 엔코아의 ci-cd/argocd/gitops-main.yaml과 함께 검토한다.
externalConfigMaps는 Kubernetes, Airflow, 파이프라인 및 기존 코드 마운트가 공급하는 참조다.
해당 내용과 Secret은 이 저장소에 복사하지 않는다. 외부 리소스의 존재·값은 이 검사로 판정하지 않는다.

저장소 루트에서 PyYAML, kubectl과 11-74 검사가 포함된 신뢰하는 엔코아 체크아웃으로 다음을 실행한다.
소유권 검사는 엔코아의 `infra/srcs/kubernetes/ci-cd/argocd/runtime_code.py`에서 검사 규칙을 읽어 실행한다.

~~~text
python -B validation/ownership/verify.py <엔코아_저장소_경로>
python -B validation/ownership/test_sources.py <엔코아_저장소_경로>
~~~

검사는 kubectl kustomize로만 렌더링한다. 앱 간 중복, 잘못된 원본, 누락·미등록 ConfigMap 참조를 차단한다.
최초 airflow-task-release 승인 이미지가 없으면 기본 검사는 실패한다. --allow-unseeded는 현황 파악 전용이다.
시험은 임시 복사본에만 가상 이미지로 초기화한다. 설정 변경만으로 Jenkins 이미지 게시를 요청하지 않는다.

### 외부 실행 코드 확인 (11-74)

`externalConfigMaps.runtimeMounts`의 4개 ConfigMap을 기존처럼 외부에서 관리한다.
프론트 Django는 `replay_clock.py`, 이전 Redis 컨슈머는 `redis_kafka.py`, Delta 드라이버는
`refined.py`, `delta_memory.py`, `feature_history.py`를 파일 단위로 읽는다.
Redis 복구 워커는 `/opt/redis-recovery` 전체를 마운트하므로 `verify-saved-restart.py`와
`partitioned_restart.py`를 함께 확인한다. 마운트 경로와 대상 컨테이너, 읽기 전용 여부를 검사한다.

로컬 소유권 검사가 성공해도 외부 코드의 내용은 확인되지 않는다. 전환 전 엔코아에서 앱별
`--runtime-hashes`로 대조한다. Redis 복구 워커의 두 파일은 엔코아 #338의 #211 사본과 고정 해시를 대조한다.
검증되지 않은 파일로 교체하거나 복구 워커의 마운트를 제거하지 않는다.
기존 소비 위치, 체크포인트, 실행 ID를 유지한다. 관련 이미지에 같은 파일이 내장됐는지는 별도 검증한다.

## 프론트와 추천 API 설정

공용 재생 환경의 기본값은 frontend-runtime의 SCREEN_BEHAVIOR_SCOPE=auto와
프론트·백엔드의 REC_HOME_EXPLORATION_ENABLED=1이다. 재생이 없으면 auto도 실시간 경로를 사용한다.
Django와 copy-static은 같은 이미지 digest를 사용한다. backend-runtime의 REC_FALLBACK_LIVE_RUN_ID는
실시간 인기 목록 게시자 ID이며 시험 RUN_ID와 구분한다.

기존 앱 전환 시에는 실제 적용값이 Git과 일치해야 한다. #258 종료만으로 탐색을 끄지 않는다.
설정 자체를 변경할 때는 승인 후 서비스별 동기화와 모든 파드의 준비를 확인한다.

| 단계 | 화면 모드 | Django 탐색 | FastAPI 탐색 |
|---|---|---|---|
| 실시간 전용 | live | 0 | 0 |
| 탐색 활성화 전 Django 준비 | auto | 1 | 0 |
| 양쪽의 동일 재생 ID 확인 후 공용 기본값 | auto | 1 | 1 |

탐색을 비활성화할 때는 FastAPI를 먼저 끄고 Django를 변경한다. Django 탐색과 live는 함께 사용할 수 없다.

최초 GitOps 전환에는 Deployment의 환경변수 참조 변경이 포함된다. 기존 설정값만 변경할 수 있는
설정 검토 잡과 구분해서 전환한다. 시험 종료와 원복 확인 후 상시 설정을 적용한다.

## 장바구니·구매 전환 요청 워커

GitOps에서 두 워커는 각각 파드 1개와 `Recreate`, 종료 유예 90초를 유지한다. 2026-12-28 대조 당시 운영의 종료 유예는 모두 30초였다. 최초 전환 시 기존 파드에는 기존 유예 시간이 적용되므로 새 요청 수신을 멈추고 처리 완료 응답을 확인한 뒤 교체한다. 워커가 이 절차를 지원하지 않거나 응답이 없으면 교체를 보류한다.

엔코아의 처리 완료 대기(최대 60초)는 파드 종료 요청 전에 진행한다. Kubernetes의 종료 유예 90초는 종료 요청 후 적용한다. GitOps 배포 사전 검사는 렌더링된 설정의 종료 유예가 90초 미만이면 중단한다. 기존 파드에서 실제로 수신 중단과 처리 완료 응답을 지원하는지는 최초 교체 전에 별도로 확인한다.

장바구니 워커는 `k8s-02`를 제외하고 `k8s-03`을 가중치 100으로 선호한다. 다른 노드에도 배치될 수 있으므로 전환 전에 노드 여유를 확인한다. 구매 전환 워커에는 이 조건을 적용하지 않는다.

2026-12-29 16:51 KST에 구매 전환 워커를 #258 전용 이미지에서 Jenkins CI #46(`7c986e8`) 이미지로 수동 교체했다. [배포 설정](apps/conversion-request-worker/deployment.yaml)에 실행 중인 이미지의 태그와 digest를 기록했다. 교체 당시 `dev`(`61dd083`), 이미지, 새 파드의 `conversion_request_worker.py` SHA-256이 일치했다. Kafka 소비자 그룹과 6개 파티션의 커밋 위치를 유지했다.

새 파드에서 수신 중단 기능의 준비 상태를 확인했다. 교체 직후 요청 유입이 없어 실제 처리 재개와 누락·중복 여부는 확인하지 못했다. 구매 전환 워커는 GitOps 동기화 상태와 수신 중단·처리 완료 응답·재개를 검증한 뒤 자동 교체를 활성화한다. 장바구니 `web-v1`은 수신 중단 지원 여부를 별도로 확인한다.

### 첫 교체 순서

1. 엔코아의 Redis 마운트 검사 호환 변경을 먼저 반영한다. GitOps의 배치·초기화 설정을 병합하고 두 워커의 자동 동기화가 꺼져 있는지 확인한다. 이때 기존 이미지 두 개는 그대로 둔다.
2. 해당 `main`을 기준으로 생성한 Jenkins 성공 빌드의 `candidate.json`과 `ci-success.json`을 확보한다. 엔코아의 `dispatcher/worker_review.py`로 워커 한 개씩 실행 중인 이미지, 복구 기준, 후보를 대조한다. 검토 결과만으로 교체를 승인하지 않는다.
3. 유입을 안전하게 멈출 수 있는 시간과 이전 이미지·배포 설정의 복구 방법을 먼저 승인받는다. 작업 종료를 증명할 수 없으면 중단한다. 아래 조건을 확인한 워커 한 개의 이미지 필드만 변경한다. 승인된 GitOps 커밋의 해당 앱만 동기화한다.

| 대상 | 이미지와 교체 범위 | 기존 작업 종료 및 재개 확인 |
|---|---|---|
| 장바구니 | `web-sha-<7자리>@sha256:<digest>`를 `apps/cart-worker`에만 반영한다. 공유 이미지의 후보에는 프론트가 함께 들어가지만 이번 전환에서 프론트 매니페스트는 유지한다. | PostgreSQL의 `CartAction` 미처리 건과 처리 중인 트랜잭션, Redis 반영 결과를 확인한다. 재개 후 같은 행동의 중복 반영 여부와 미처리 건 소진을 확인한다. |
| 구매 전환 | `conversion-worker-sha-<7자리>@sha256:<digest>`를 `apps/conversion-request-worker`에만 반영한다. API는 유지한다. | 기존 그룹·토픽과 파티션별 커밋 위치를 기록한다. 지연 지표가 유효하고 진행 중·버퍼·지연 건수가 모두 0인지 확인한다. 재할당 후 오프셋 후퇴와 누락·중복 없이 소비가 재개되는지 확인한다. |

4. 기존 파드가 완전히 끝나고 새 파드 한 개가 Ready인지 확인한다. 실제 digest와 선언이 일치하고 처리 중단·재개 시험, 서비스별 결과, `Synced / Healthy`를 확인해야 다음 워커로 넘어간다. 실패하면 후속 교체를 중단하고 유입을 차단한 상태에서 기존 digest와 설정을 함께 복원한다. 데이터와 소비 위치를 과거로 되돌리지 않는다.
5. 자동화 전환은 새 파드에서 수집한 처리 중단 지원 근거로 별도 검토한다. 이전 워커가 응답하지 않는다고 처리 완료를 대신 기록하거나 기존 검사를 해제하지 않는다.

## MLflow 최초 전환

2026-12-29에 실행 중인 `mlflow-v1`의 digest와 GitOps 고정값이 일치했다. Service의 포트와 선택자, 저장소 참조도 일치했다. 태그에 digest를 추가하면 파드 템플릿이 바뀐다. 파드 1개를 `Recreate`로 교체하는 동안 추적 요청이 중단될 수 있다.

1. 엔코아의 `infra/srcs/kubernetes/ci-cd/argocd/gitops_cutover.py mlflow-baseline`으로 검토한 main의 `apps/mlflow`와 현재 실행본을 비교한다. 첫 동기화 범위는 같은 이미지의 digest 고정과 기존 리소스 인수까지다. 다른 CI 후보나 설정 변경은 분리한다.
2. 자동 동기화를 끈 상태에서 MLflow와 Airflow 잠금, 신규 기록 중지, 실험·태스크·학습 유휴, Secret 참조, 복구 이미지 가용성, 기존 실험과 아티팩트 읽기를 확인한다. 엔코아 CI/CD README의 `mlflow-preflight`로 근거를 검토한다. 검토 도구는 잠금을 획득하거나 동기화를 실행하지 않는다.
3. 별도 승인 후 MLflow 하나만 동기화한다. 새 파드, Service 연결, 동일한 실험과 아티팩트, 해당 main 커밋의 성공 이력을 확인한 후에만 자동화 전환을 검토한다. 첫 동기화 실패 시에는 이전 Argo CD 이력이 없을 수 있다. 잠금과 쓰기 중지를 유지하고 검토한 기존 설정·고정 digest로 수동 복구를 승인받는다. DB와 객체 저장소는 되돌리지 않는다.
4. 이후 이미지 변경마다 `CD_RECOVERY_PAIRS`의 `mlflow` 항목에 승인 대상 개발 SHA와 직전 GitOps main SHA의 호환성 검토가 필요하다. 최초 기준을 CI 게시 성공으로 등록하지 않는다. `validation/ownership/test_cutover.py`는 임시 저장소에서 이미지 단독 변경과 이전 Git 트리 복원을 검사한다. 클러스터에 이미지를 다시 내려받을 수 있는지는 별도 확인한다.

## 재생용 Spark·Delta 정지 상태

2026-12-28 대조 당시 정지된 `spark-nov-full`의 `spark-decision`과 `delta`의 `delta-loader`를 각각 `replicas: 0`으로 유지한다. 이미지가 바뀌어도 정지 상태를 유지하고, 기존 CD 검사는 정지된 드라이버의 배포를 차단한다. 별도 실시간 서비스와 피드백 적재는 이 정책의 대상에서 제외한다.

2026-12-29에 `default`의 정지된 Deployment와 ReplicaSet 이력을 GitOps `add89d2`와 대조했다. 아래 값은 `nov-full-20261212-run` 재개용이다. 드라이버 메모리 요청량과 상한은 같다. 두 작업은 공용 `spark-streaming-resources`를 읽고 개별 실행 인자로 메모리를 지정한다. 공용 설정은 변경하지 않는다.

| 드라이버 | 드라이버 CPU·메모리 | 실행기 1개당 힙 + 오버헤드 | 배치 상한 |
|---|---|---|---|
| `spark-decision` | 1500m · 4Gi | 4Gi + 1536Mi | 16,000 |
| `delta-loader` | 1500m · 5Gi | 4Gi + 3Gi | 64,000 · 트리거 30초 |

- **판정** — 운영 리비전 18(12월 18일)은 오버헤드 3Gi를 사용한다. 12월 21일 [엔코아 PR #380](https://github.com/encore-ai-campus/MLO01-FINAL-5TEAM/pull/380)과 GitOps `49017ef`가 워커 여유 확보를 위해 1536Mi로 줄였다. 이 변경을 유지한다. 실행기 2개 기준 요청량이 총 3Gi 줄어든다. 첫 적용 전 차이를 검토하고 재개 후 메모리 최고치, 재시작, 처리 지연을 확인한다. 기존 인자 일치 검사를 우회하지 않는다.
- **적재** — 운영 리비전 6·7·14에서 배치 상한이 4,000 → 32,000 → 64,000으로 증가했다. GitOps 최초 이관본에는 4,000이 남았고 `eb0a02e`는 드라이버 요청량만 맞췄다. 리비전 14의 실행기 메모리, 배치 상한과 `--benchmark-progress` 진행 로그를 유지한다. `DATA06_DELTA_HISTORY_MAX_ROWS`는 별도의 이력 조회 제한이다. 공용 기본값(힙 3Gi + 오버헤드 1Gi) 대비 실행기 2개의 요청량이 총 6Gi 증가하므로 노드별 여유를 확인한다.

**동기화 직전에 실제 파드 수와 실행 상태를 다시 확인한다.** 실행 중인 드라이버에 0개 설정을 동기화하면 해당 작업이 중단된다. 이미 재개했다면 동기화를 보류한다. 재개 시에는 실행 ID, Kafka 소비 위치, 체크포인트, `delta-state` PVC, 실행기 자원과 Delta 배치 크기를 대조한 뒤 별도 승인으로 기동 설정을 변경한다.

## Redis 소비 및 Delta 적재 이관

2026-12-20 17:56 KST에 저장한 관측값과 초기 이관본을 대조했다. Redis 컨슈머 3개와 복구 감시 워커 1개의 data06 digest는 1712f3a3f306, Delta 드라이버 1개의 spark-stream digest는 d1ac1ad15932로 시작한다. Delta 실행기는 드라이버의 DELTA_IMAGE를 참조한다. 실행기 자체의 실행 기록은 이 대조에 포함하지 않았다.

Redis는 반드시 `apps/redis-consumer` 단위로 렌더링한다. 단독 deployment.yaml 적용은 금지한다.
기존 `38d0e69`에서는 kustomization.yaml의 한시적 패치가 기존 코드 마운트를 복원한다.
엔코아 #338의 전환 검사 지원 버전을 먼저 준비한다. 승인된 새 data06 이미지로 처음 교체할 때
컨슈머와 복구 워커의 digest 변경 및 패치 제거를 같은 Git 변경으로 기록한다.
새 컨슈머는 이미지의 `redis_kafka.py`와 `replay_policy.py`를 사용한다.
외부 ConfigMap은 복구용으로 목록에 남기고 내용과 이름을 보존한다. 이전 버전으로 복구할 때는
기존 이미지와 패치를 함께 복원한다. 복구 원본 해시나 그룹·소비 위치가 다르면 자동 복구를 중지한다.
복구 워커의 두 파일, Prometheus 보조 이미지와 Delta 코드 마운트는 그대로 유지한다.

2026-12-29 운영의 컨슈머 볼륨과 마운트 순서는 `state` → `metrics-library` → `redis-users`다. 기존 GitOps 패치는 코드 마운트를 두 번째에 추가했다. **두 순서를 모두 검증하는 엔코아 검사 코드를 먼저 반영한 뒤** 운영 순서의 GitOps 패치를 반영한다. 두 패치의 마운트와 볼륨 위치를 서로 섞지 않는다.

관측 당시 `redis-consumer-run`의 실행 ID와 `nov-full-20261212-run`의 실행 ID가 달랐다. 컨슈머는 `envFrom`보다 우선하는 개별 `RUN_ID` 참조로 후자를 사용한다. 이 차이를 이유로 실행 ID를 바꾸지 않는다. 전환 전에는 실제 소비자 그룹, 파티션별 커밋 위치와 복구 작업 진행 여부를 별도로 확인한다.

nov-full-20261212-run은 기존 실행 설정의 참조다. 현재 재생 여부나 새 시험 ID로 해석하지 않는다. 실행 ID와 토픽, 그룹별 오프셋, delta-storage의 체크포인트 경로와 delta-state PVC는 이미지 교체로 바꾸지 않는다. live-redis-consumer는 별도 대상이다.

Redis 컨슈머는 `libs.features.redis_purchase_inputs:calculate`로 입력 6개를 계산해 `sequence-input-v1` 요청을 구매 전환 워커의 `rec_conversion_request` 토픽에 발행한다. 발행 인자 3개가 모두 빠지면 메트릭 검사가 정상이어도 요청이 발행되지 않으므로 워커의 구독 토픽과 함께 검사한다. `--benchmark-progress`는 기존 처리 위치와 지연 로그를 유지한다.

`provide-prometheus-client`는 권한 상승을 차단하고 `python -B`로 라이브러리를 공유 볼륨에 복사한다. 컨슈머는 복사본을 읽기 전용으로 마운트하고 `apply-metrics` 포트(9110)의 `/metrics`로 준비 상태를 확인한다. 전환 전에는 운영과 실행 인자, 초기화 명령 문자열, 마운트 순서를 대조한다.

초기화 컨테이너에는 `metrics-library` 임시 볼륨만 연결하며 Redis 접속 정보나 실행 설정을 전달하지 않는다. 컨슈머는 Kafka에 기록된 소비 위치를 사용한다. 실행 ID, 입력 토픽, 시작 오프셋은 `nov-full-20261212-run`의 명시적 키 참조를 유지한다. `redis-consumer-run`에서 `DATA06_REDIS_GROUP_ID`를 추가로 지정하면 전환을 중단한다. 실행 인자·초기화 명령·마운트 순서가 달라도 이미지 교체를 중단하므로 설정 차이는 이미지 교체 전에 별도로 해소한다.

### Redis 최초 동기화와 이미지 교체 순서 (#1, 11-103)

1. 엔코아의 `redis_handover.py`, `gitops_cutover.py`가 반영된 검사 버전으로 두 저장소를 대조한다. 검토한 GitOps main에서 `apps/redis-consumer`를 렌더링한다. 첫 인수는 소비자 3개, 복구 감시기 1개와 기존 `38d0e69` 이미지, 코드 ConfigMap 두 개, 초기화 이미지 및 `delta-state` PVC를 보존한다. 다른 앱이나 새 이미지는 섞지 않는다.
2. 엔코아 CI/CD README의 `redis-baseline`으로 검토용 기준을 만든다. `redis-preflight`에서는 실제 파드별 파일 해시, 승인된 실행 ID, 소비자 그룹과 파티션, 배포 잠금 및 유휴 상태를 확인한다. 중지된 관련 Job도 재개를 막을 수 없다면 보류한다. 기존 설정이나 작업을 임의로 삭제하지 않는다.
3. 별도로 승인받은 수동 동기화 후에 같은 파드와 컨테이너, 실행 코드, 기존 PVC, 그룹과 커밋 위치가 유지됐는지 확인한다. 해당 커밋의 Argo CD 성공 이력과 증빙이 모두 있을 때 자동화 전환을 검토한다. 원본 대조만으로는 진행하지 않는다.
4. 이후 새 `data06` 이미지를 승격할 때는 최신 main 기준 CI 후보와 복구 호환성 확인이 필요하다. `replay`도 같은 이미지를 쓰므로 대상 목록 전체를 검토한다. 복구 감시기 파일 두 개와 PVC는 계속 읽기 전용으로 유지한다. 실패 시 기존 이미지와 패치를 같은 Git 트리로 복구하고 실파일까지 다시 확인한다. Kafka 위치가 이미 이동했다면 자동 복구를 멈춘다.

로컬 검사는 아래 명령으로 실행한다. 실제 실행 상태와 코드 마운트 내용은 확인하지 않는다.

~~~text
python -B validation/streams/test_streams.py <엔코아_저장소_경로>
~~~

## 엔코아 CI와 배포 원본 대조

배포 입력은 apps 아래에 둔다. validation은 오프라인 검증용이며 Argo CD 리소스로 등록하지 않는다. 엔코아 저장소의 DAG 업무 코드와 이 저장소의 배포용 사본은 계속 대조한다. Airflow의 버전 외 구조 기준은 `validation/airflow-ml/structure.json`에 있다. 구조 변경은 필드별 차이를 검토한 뒤 기준을 갱신한다.

두 워크트리가 나란히 있을 때 이 저장소 루트에서 `python -B validation/ownership/test_cutover.py ../infra-338-gitops`로 확인한다. Python 3.11 이상, PyYAML, kubectl 클라이언트가 필요하다. 웹·API·워커·재생·일 배치·Airflow·ML·MLflow에 대해 임시 사본에 합성 digest를 적용해 설정과 다음 Job 템플릿을 검사한다. 운영 데이터, 체크포인트, 실제 레지스트리나 승인 결과는 확인하지 않는다.

### 엔코아 변경과 병합 순서 확인

엔코아의 검증 코드가 먼저 필요하다. 로컬 비교 기준은 엔코아 `ec41c0e`다. 이 저장소 루트에서
`python -B validation/ownership/check_pair.py <신뢰한 엔코아 워크트리> --base origin/main`을 실행한다.
로컬 Git 기준과 수정본 각각에서 Kustomize, 합성 이미지 후보, 다음 Job 설정과 고정 입력을 확인한다.
PyYAML과 kubectl이 필요하다. 기존 엔코아 서비스 YAML과 앱 정의는 복사하지 않는다.
이 검사로 기존 테스트의 YAML 의존성이나 실제 클러스터 전환까지 확인할 수는 없다.
