---
from:
  - 010_executor/executor.md#ロック読み取り
at: READ COMMITTED では
---

```mermaid
sequenceDiagram
    participant E as エグゼキュータ
    participant G as ストレージエンジン
    E->>G: 行を読む
    alt 行ロックを取って返す
        G-->>E: 行ロックを取った行
        E->>E: WHERE を評価する
        opt WHERE に合わない
            E->>G: 合わなかった行を知らせる
            G->>G: その行に取った行ロックを解放する
        end
    else ロックを待たずに最後にコミットされた版を返す (UPDATE)
        G-->>E: 最後にコミットされた版
        E->>E: WHERE を評価する
        alt WHERE に合わない
            E->>G: 合わなかった行を知らせる
        else WHERE に合う
            E->>G: 同じ行をロックを取って読み直す
        end
    end
```
