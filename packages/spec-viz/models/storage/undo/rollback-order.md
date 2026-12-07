---
from:
  - 011_storage/006_undo/undo_log.md#ロールバック
  - 011_storage/006_undo/undo_log.md#undo ログレコード
at: ステートメントだけを戻すときは
---

```mermaid
sequenceDiagram
    participant T as トランザクション
    participant I as 挿入 undo ログ
    participant U as 更新 undo ログ
    T->>I: ステートメント 1: 行 1 を挿入し、番号 0 の undo ログレコードを書く
    T->>U: ステートメント 2: 行 2 を更新し、番号 1 を書く
    T->>U: ステートメント 3 (開始時点の番号は 2): 行 3 と行 4 に削除マークを付けて番号 2 と 3 を書き、エラーになる
    Note over T,U: ステートメント 3 だけを戻す
    U->>T: 最も新しい番号 3 を取り出し、行 4 の削除マークを戻す
    U->>T: 番号 2 を取り出し、行 3 の削除マークを戻す (開始時点の番号に達したので止める)
    Note over T,U: トランザクション全体を戻す
    U->>T: 2 つの undo ログで最も新しい番号 1 を取り出し、行 2 の更新を戻す
    I->>T: 番号 0 を取り出し、行 1 の挿入を戻す
    T->>T: undo ログを、トランザクションの終わりの規則で後始末する
```
