# 청크 기반 파일 전송 시스템 (G1HW4)

데이터통신 수업 팀 과제 · 3인 · 2024.11 · Python, TCP 소켓, 멀티스레드

클라이언트 4개가 각자 가진 약 500MB 파일을 128KB 조각(청크)으로 나눠, 서버를 거쳐 서로 주고받는 프로그램입니다. 서버는 파일을 저장하지 않고 요청과 데이터를 전달만 합니다. 전송이 끝나면 모든 클라이언트가 파일 4개를 갖게 되고, MD5 해시로 원본과 같은지 확인합니다.

데이터통신 과제 시리즈: [캐시 서버 파일 전송 (G1HW2)](https://github.com/1eodran/cache-file-server-G1HW2) · [스레드 풀 수식 계산 서버 (G1HW3)](https://github.com/1eodran/thread-pool-calculator-G1HW3) · **청크 기반 파일 전송 (G1HW4)**

[역할](#역할) · [구조](#구조) · [구현 내용](#구현-내용) · [실행 방법](#실행-방법) · [트러블슈팅](#트러블슈팅) · [한계](#한계)

## 역할

| | 이름 | 담당 |
| :---: | --- | --- |
| <a href="https://github.com/1eodran"><img src="https://github.com/1eodran.png?size=120" width="60" alt="권수현"></a> | 권수현 ([1eodran](https://github.com/1eodran)) | 알고리즘 설계 · 구현, 발표, README 작성 |
| <a href="https://github.com/skaxodls"><img src="https://github.com/skaxodls.png?size=120" width="60" alt="남태인"></a> | 남태인 ([skaxodls](https://github.com/skaxodls)) | 알고리즘 설계 · 구현, 디버깅 |
| <a href="https://github.com/mino0427"><img src="https://github.com/mino0427.png?size=120" width="60" alt="안민호"></a> | 안민호 ([mino0427](https://github.com/mino0427)) | 클라이언트 · 서버 연결, 로그 정의, README 작성 |

원본 저장소: [mino0427/G1HW4](https://github.com/mino0427/G1HW4)

## 구조

```mermaid
flowchart LR
    A["클라이언트 A<br/>A.file"]
    B["클라이언트 B<br/>B.file"]
    S["서버 (Google Cloud)<br/>요청 큐 · 응답 큐"]
    C["클라이언트 C<br/>C.file"]
    D["클라이언트 D<br/>D.file"]
    A <--> S
    B <--> S
    S <--> C
    S <--> D
```

청크 하나는 이 순서로 전달됩니다.

```mermaid
sequenceDiagram
    participant A as 클라이언트 A
    participant S as 서버
    participant B as 클라이언트 B
    A->>S: REQUEST_CHUNK (B의 0번 청크)
    Note over S: 요청 큐에 4개가 모이면 전달
    S->>B: REQUEST_CHUNK
    B->>S: CHUNK_DATA
    Note over S: 응답 큐에 4개가 모이면 전달
    S->>A: SEND_CHUNK
```

## 구현 내용

### 순환 요청

한 클라이언트에 요청이 몰리지 않도록, 라운드마다 네 클라이언트가 서로 다른 상대에게 요청합니다. 매 라운드에 모든 클라이언트가 청크를 하나씩 보내고 하나씩 받습니다.

| 라운드 | A | B | C | D |
| :---: | :---: | :---: | :---: | :---: |
| 1 | B | C | D | A |
| 2 | C | D | A | B |
| 3 | D | A | B | C |

### 메시지 구분

TCP는 메시지의 경계를 알려 주지 않아 구분자를 직접 정했습니다. `<EoH>`는 헤더의 끝, `<END>`는 메시지의 끝입니다. 받은 데이터를 버퍼에 쌓다가 `<END>`가 나오면 메시지 하나로 처리합니다.

### 멀티스레드와 큐

서버는 클라이언트마다 스레드를 하나씩 만들고, 모든 스레드가 요청 큐와 응답 큐를 함께 씁니다. 큐에 4개가 모이면 한 라운드로 보고 한꺼번에 전달합니다.

### 가상 시스템 클락

실제 시간 대신 클라이언트별로 정한 전송 시간을 더해 기록합니다. 라운드마다 가장 늦은 클라이언트의 시각에 맞춰 동기화합니다.

| 클라이언트 | 청크 전송 | 그 밖의 메시지 |
| :---: | :---: | :---: |
| A | 6 msec | 0.6 msec |
| B | 7 msec | 0.7 msec |
| C | 8 msec | 0.8 msec |
| D | 9 msec | 0.9 msec |

## 실행 방법

Python 3만 있으면 됩니다. 과제에서는 서버를 Google Cloud(Debian, e2-micro)에, 클라이언트 4개를 로컬 PC에서 실행했습니다.

1. `client.py`와 같은 폴더에 `A.file`, `B.file`, `C.file`, `D.file`을 둡니다. 네 파일의 크기는 같아야 합니다.
2. `client.py`의 `start_client(host=...)`를 서버 주소로 바꿉니다. 한 PC에서 모두 실행하면 `127.0.0.1`입니다.
3. 서버를 실행합니다.

   ```bash
   python server.py
   ```

4. 터미널 4개에서 클라이언트를 하나씩 실행합니다. 4개가 모두 연결되면 전송이 시작됩니다.

   ```bash
   python client.py
   ```

받은 파일은 `A_B_complete.file`(A가 받은 B 파일)처럼 저장되고, 마지막에 파일별 MD5 해시가 출력됩니다. 로그 메시지 설명은 [AllDefinedLogs.txt](AllDefinedLogs.txt)에 있습니다.

## 폴더 구성

| 위치 | 내용 |
| --- | --- |
| `server.py`, `client.py` | 최종 코드 |
| `최종/` | 과제 때 서버 주소로 실행한 `server.py` |
| `G1HW4/`, `ksh/`, `mino/` | 개발 중 팀원별로 작업한 코드 |
| `HW4description.pdf` | 과제 설명서 |

## 트러블슈팅

**받은 파일의 MD5 불일치 → 구분자 제거 방식 변경** (2026.12 수정)

- 증상: 무작위 데이터로 만든 8MB 파일을 주고받으면 12개 중 9개의 MD5가 원본과 다름
- 원인: 구분자 `<END>`를 `rstrip(b"<END>")`로 제거함. `rstrip`은 문자열이 아니라 `<`, `E`, `N`, `D`, `>` 글자를 모두 지우기 때문에, 청크가 이 글자로 끝나면 데이터까지 잘림
- 해결: 마지막 5바이트만 잘라내도록 `chunk_data[:-len(b"<END>")]`로 변경
- 확인: 같은 파일로 다시 실행해 12개 모두 원본과 MD5 일치

## 한계

- **고정된 클라이언트 수:** 4개가 모두 연결되어야 시작하고, 중간에 하나가 끊기면 큐가 4개로 차지 않아 전송이 멈춥니다.
