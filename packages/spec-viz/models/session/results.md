---
from:
  - 004_session/internal_session.md#処理の流れ
at: 実行結果は溜めずに
---

```mermaid
sequenceDiagram
    participant E as エグゼキュータ
    participant S as 内部セッション
    participant G as デリゲート
    participant C as クライアント
    E->>G: カラム定義 (まとめて)
    G->>C: プロトコルのメッセージ
    E->>G: 行 (1 行取り出すたびに)
    G->>C: プロトコルのメッセージ (行を受け取るたびに)
    S->>G: 警告と完了
    G->>C: プロトコルのメッセージ
```
