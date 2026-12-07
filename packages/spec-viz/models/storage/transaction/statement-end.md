---
from:
  - 011_storage/008_transaction/transaction.md#ステートメントの終わり
  - 011_storage/008_transaction/transaction.md#コミット
---

```mermaid
flowchart TD
    A["ストレージエンジンが、ステートメントの終わりの知らせを受ける"] --> B{"BEGIN の中か"}
    B -- "いいえ" --> C["トランザクションをコミットする"]
    B -- "はい" --> S["今の undo ログレコードの番号を、次のステートメントの開始時点のセーブポイントにする"]
    S --> R{"READ COMMITTED か"}
    R -- "はい" --> RV["Read View を閉じる"]
    R -- "いいえ" --> K["Read View を閉じない"]
```
