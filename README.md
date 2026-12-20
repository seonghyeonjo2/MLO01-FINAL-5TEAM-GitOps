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
