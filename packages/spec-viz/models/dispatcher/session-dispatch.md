---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#種別ごとの振り分け
---

```mermaid
flowchart TD
    R["セッションが<br/>リクエストを<br/>受け取る"] --> K{"kill 済みか"}
    K -- "はい" --> SELF["セッションが<br/>自分で処理する"]
    K -- "いいえ" --> S{"Session.Close<br/>Connection.Close<br/>Session.Reset<br/>のどれかか"}
    S -- "はい" --> SELF
    S -- "いいえ" --> D["ディスパッチャ<br/>に渡す"]
    D --> PRE{"Expect<br/>ブロックの<br/>事前判定を<br/>通るか"}
    PRE -- "いいえ" --> PE["Error を送る"]
    PRE -- "はい" --> T["種別で<br/>振り分けて<br/>処理する"]
    T --> E{"処理が<br/>エラーを<br/>返したか"}
    E -- "いいえ" --> NEXT["次の<br/>リクエストへ<br/>進む"]
    E -- "はい" --> TE["Error を送る"]
    TE --> POST["Expect<br/>ブロックの<br/>事後判定を<br/>する"]
    POST --> SEV{"エラーの<br/>深刻度"}
    PE --> SEV
    SEV -- "ERROR" --> NEXT
    SEV -- "FATAL" --> CLOSE["セッションを<br/>閉じる"]
```
