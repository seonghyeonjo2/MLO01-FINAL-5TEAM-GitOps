# 프론트 테스트 결제 전환

이 배포 원본은 `TOSS_ENABLED=1`로 테스트 결제를 요청한다. `0`으로 설정하면 기존 구매 경로를 사용한다.

## 활성화 전

1. #526과 결제 검사 명령이 들어간 웹 이미지 및 DB의 store.0010 적용을 확인한다. 토스 결제 시연은 재생을 멈춘 상태에서 진행한다.
2. 현재 공개 HTTPS 주소가 `DJANGO_PUBLIC_ORIGIN`과 같고 Django가 해당 호스트를 허용하는지 확인한다. Quick Tunnel 재기동으로 주소가 변경되면 함께 갱신한다.
3. 별도 승인 후 default 네임스페이스의 `frontend-toss-test` Secret에 동일 상점의 테스트 API 개별 연동 키를 등록한다. 필드 이름은 `TOSS_CLIENT_KEY`와 `TOSS_SECRET_KEY`다. 장바구니 워커와 공유하는 `frontend-env`에 넣지 않는다. 값은 Git, 빌드 로그, 채팅에 남기지 않는다.
4. Jenkins가 Secret 키 이름을 확인할 수 있는지 확인한다. 배포 승인 전에 `kustomization.yaml`의 `TOSS_ENABLED=1`과 #526이 포함된 웹 이미지 digest를 함께 확인한다. 프론트 교체 후 공개 주소에서 테스트 결제 성공·실패 복귀를 확인한다.

Django 컨테이너만 두 키를 참조한다. Secret이 이미 있으면 OFF인 파드에도 환경변수로 전달된다. ON에서는 CD가 두 키의 존재를 요구하고 새 파드의 startupProbe가 테스트 키 형식, HTTPS 원본 및 허용 호스트를 확인한다. 실제 상점과 키 쌍의 유효성은 이 검사로 확인되지 않는다.

문제가 있으면 설정을 0으로 복구하고 승인된 배포 절차로 반영한다. Secret만 바꿔도 기존 파드의 환경변수는 갱신되지 않는다. 교체를 확인하기 전에 Secret을 삭제하지 않는다.
