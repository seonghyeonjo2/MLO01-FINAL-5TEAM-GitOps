# 대화형 상품 추천 배포 준비

기존 Django와 FastAPI를 사용한다. 두 서비스의 기본값은 `CHAT_ENABLED=0`이다. 자료가 없어도 기존 서비스에는 새 PVC가 필요하지 않다. 이미지 digest와 외부 서비스 포트는 이 단계에서 바꾸지 않는다.

## 자료 검수

읽기 전용으로 공유할 버전별 PVC의 루트에 다음 두 디렉터리를 준비한다. PVC 이름과 실물 자료는 자동 생성하지 않는다. 모델, 원본 자료, 토큰은 Git에 넣지 않는다.

- `assets/assets.sha256`에는 assets 기준의 SHA-256과 상대 경로를 기록한다.
- `assets/week7-data03/models/multilingual-e5-small/`에는 model_int8.onnx, tokenizer.json, revision이 필요하다.
- `assets/week7-data03/v3-multilingual-e5-small/`에는 names.csv, vectors.npy가 필요하다.
- `dates/`에는 web/preview323/export_days.py가 만든 manifest.json, catalog.json.gz 및 UTC 날짜별 YYYY-MM-DD.json.gz가 필요하다. 정확히 자정에 시작하는 경우 전날 파일도 포함한다.
- 자료 제공자가 확인한 해시와 두 목록을 먼저 대조한다. 배포 내내 같은 스냅샷을 사용한다.

GitOps 루트에서 Python 3.12, PyYAML, NumPy와 API의 requirements-chat.txt 의존성이 있는 환경을 사용한다. 아래 명령은 로컬 파일만 읽고 성공한 경우에만 검토용 패치를 표준 출력에 쓴다. 기간은 실제 재생 범위로 지정한다.

```sh
PYTHONPATH="$ENCORE/data-pipeline" python -B validation/chat/verify.py "$RELEASE_ROOT" "$FIRST_UTC_DAY" "$LAST_UTC_DAY" --claim "$CHAT_PVC"
python -B -m unittest discover -s validation/chat
```

## 반영 순서

1. 두 백엔드 노드에서 동일한 PVC를 읽을 수 있는지 확인한다. 자료 검증 결과로 나온 패치를 apps/backend/chat.yaml에 저장하고 같은 디렉터리의 kustomization.yaml에 아래 항목을 추가한다. 패치에는 이미지와 활성화 설정이 없다.

   ```yaml
   patches:
     - path: chat.yaml
   ```

2. `kubectl kustomize apps/backend`로 기존 모델 설정과 Secret 마운트가 남았는지 확인한다. assets와 dates는 읽기 전용이고 /var/log/shop-chat은 파드 전용 임시 공간이다. 파드가 교체되면 이 로그는 사라진다.
3. 승인된 Dockerfile.chat 최종 API 이미지로 교체한 다음 backend-runtime의 CHAT_ENABLED만 1로 변경한다. 기존 승인 및 상태 검사를 유지한다. API 인증 누락 401, Redis DB 0 시계 읽기와 DB 1 대화 상태, PostgreSQL 읽기 권한, 워커별 메모리와 로그 쓰기 권한을 확인한다.
4. 인증·시점·근거 검증이 끝난 뒤 같은 소스의 웹 이미지로 교체하고 frontend-runtime의 CHAT_ENABLED를 1로 변경한다. 로그인과 익명 세션 분리, 후속 질문, 구매 상품 제외, 초기화를 확인한다. 실제 LLM 설정은 별도 합의 전까지 비워 둔다.
5. 복귀 시 웹을 먼저 0으로 돌리고 API도 0으로 돌린다. 필요한 경우 검증된 이전 이미지와 마운트 구성을 복원한다. 공유 Redis 데이터와 PVC를 삭제하지 않는다.

합성 테스트의 모델 파일은 형식 검사 전용이다. 실제 배포용 패치 출력에는 실제 ONNX 인코더 로딩과 384차원 질의 벡터 검사가 추가로 필요하다.
