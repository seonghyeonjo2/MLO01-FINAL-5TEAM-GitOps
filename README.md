# MLO01-FINAL-5TEAM-GitOps
MLO01 FINAL 5TEAM의 Kubernetes 배포 전용 GitOps 저장소입니다. Jenkins CI에서 검증한 컨테이너 이미지 버전과 Kubernetes 매니페스트를 관리하고 Argo CD를 통해 배포합니다.

## 배포 원본 및 ConfigMap 소유 범위

전환 후 main의 apps가 배포 설정 원본이다. migration/ownership/sources.yaml에서 앱 경로와
관리할 ConfigMap을 지정한다. 경로를 바꿀 때 엔코아의 ci-cd/argocd/gitops-main.yaml과 함께 검토한다.
externalConfigMaps는 Kubernetes, Airflow, 파이프라인 및 기존 코드 마운트가 공급하는 참조다.
해당 내용과 Secret은 이 저장소에 복사하지 않는다. 외부 리소스의 존재·값은 이 검사로 판정하지 않는다.

저장소 루트에서 PyYAML, kubectl과 엔코아 로컬 체크아웃으로 다음을 실행한다.

~~~text
python -B migration/ownership/verify.py <엔코아_저장소_경로>
python -B migration/ownership/test_sources.py <엔코아_저장소_경로>
~~~

검사는 kubectl kustomize로만 렌더링한다. 앱 간 중복, 잘못된 원본, 누락·미등록 ConfigMap 참조를 차단한다.
최초 airflow-task-release 승인 이미지가 없으면 기본 검사는 실패한다. --allow-unseeded는 현황 파악 전용이다.
시험은 임시 복사본에만 가상 이미지로 초기화한다. 설정 변경만으로 Jenkins 이미지 게시를 요청하지 않는다.

## 프론트와 추천 API 설정

상시 설정은 frontend-runtime의 SCREEN_BEHAVIOR_SCOPE=live와 두 runtime ConfigMap의
REC_HOME_EXPLORATION_ENABLED=0이다. 웹 이미지 교체 시 Django와 copy-static은 같은 digest를 사용한다.
backend-runtime의 REC_FALLBACK_LIVE_RUN_ID는 실시간 인기 목록 게시자 ID다. 시험 RUN_ID와 구분한다.

#258 재생 연동 시험 중에는 상시 설정으로 동기화하지 않는다. 승인된 시험에서만 다음 순서로
config-review에서 서비스별 설정 변경을 검토한다. 매 단계 해당 앱의 동기화와 모든 파드의 준비를 확인한다.

| 단계 | 화면 모드 | Django 탐색 | FastAPI 탐색 |
|---|---|---|---|
| 상시 | live | 0 | 0 |
| 화면 준비 | auto | 1 | 0 |
| 동일 재생 ID 확인 후 시험 | auto | 1 | 1 |
| API 원복 | auto | 1 | 0 |
| 화면 원복 | live | 0 | 0 |

최초 GitOps 전환에는 Deployment의 환경변수 참조 변경이 포함된다. 기존 설정값만 변경할 수 있는
설정 검토 잡과 구분해서 전환한다. 시험 종료와 원복 확인 후 상시 설정을 적용한다.

## 구매 전환 요청 워커

2026-12-20 확인한 #258 전용 이미지 digest를 최초 이관 기준으로 고정했다. 태그의 13c31b88f54f는 수정 소스의 해시 앞자리이며 Jenkins 성공 커밋이 아니다. 기존 코드 ConfigMap을 마운트하지 않는다. 토큰과 Kafka 그룹은 유지한다.

이후에는 전용 conversion-worker-sha-<7자리>@sha256:<digest> 후보만 사용한다. API의 이미지 교체와 분리한다. 단일 Recreate와 종료 유예 90초를 유지한다. 기존 워커가 drain 준비 및 처리 완료를 증명하지 못하면 자동 교체를 보류한다. 첫 전환 전 재할당 후 소비 재개와 미처리 요청, 커밋 위치를 확인한다.
