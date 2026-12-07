---
from:
  - 011_storage/010_recovery/recovery.md#戻す順序
  - 011_storage/010_recovery/recovery.md#DDL ログの再生とパージの再開
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant M as 起動の手順のスレッド
    participant B as 背景でのロールバックのスレッド
    participant T as 復元したトランザクション
    S->>M: ディクショナリのリカバリを指示する
    M->>T: ディクショナリを変更していたものを戻す
    S->>M: リカバリ後の処理を指示する
    M->>M: DDL ログを再生する
    M->>B: 背景でのロールバックを始める
    B->>B: 戻すテーブルごとに、共有のメタデータロックを取る
    B-->>M: 取り終えた (起動の手順を先に進ませる)
    M->>M: バッファプールの読み戻しを始める
    M->>M: パージのスレッドを始める
    alt 残りのうちコミット済みのもの
        B->>T: 後始末だけをする
    else 残りのうち進行中のもの
        B->>T: undo ログで全体を戻し、最後にコミットと同じ手順で終える
    end
```
