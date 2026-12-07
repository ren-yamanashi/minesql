---
from:
  - 011_storage/008_transaction/transaction.md#コミット
at: 書き込んでいないトランザクションのコミットは
---

```mermaid
sequenceDiagram
    participant T as トランザクション
    participant K as 行ロック
    T->>T: Read View を閉じる
    T->>K: 行ロックを解放する
    T->>T: 状態を未開始に戻す
```
