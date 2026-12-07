---
from:
  - 003_dispatcher/command_dispatcher.md#実行モデル
  - 003_dispatcher/command_dispatcher.md#ディスパッチャが保証する規則
---

```mermaid
sequenceDiagram
    participant C as クライアント
    participant B as 接続の受信バッファ
    participant W as ワーカースレッド
    C->>B: リクエスト 1
    C->>B: リクエスト 2 (リクエスト 1 のレスポンスを待たずに送る)
    W->>B: リクエスト 1 のフレームを読み出す
    W->>W: リクエスト 1 を処理する
    Note over B: リクエスト 2 は、読み出されるまで受信バッファに残る
    W-->>C: リクエスト 1 のレスポンス
    W->>B: リクエスト 1 のレスポンスを送り終えてから、リクエスト 2 のフレームを読み出す
    W->>W: リクエスト 2 を処理する
    W-->>C: リクエスト 2 のレスポンス
```
