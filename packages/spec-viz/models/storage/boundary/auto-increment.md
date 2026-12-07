---
from:
  - 011_storage/001_boundary/storage_boundary.md#AUTO_INCREMENT の採番
  - 011_storage/001_boundary/storage_boundary.md#担うこと
---

```mermaid
sequenceDiagram
    participant S as サーバー
    participant G as ストレージエンジン
    Note over S,G: 例: 3 行の INSERT (現在のカウンタは 5、開始値と増分は 1)
    Note over S: AUTO_INCREMENT のカラムが NULL か 0 の行を挿入する前に予約する
    S->>G: AUTO_INCREMENT の値を予約する (増分 1、開始値 1、欲しい数 3)
    G->>G: テーブルのミューテックスを持って、カウンタの値を開始値と増分の並びに切り上げ、最初の値にする
    G->>G: 予約した最後の値の次の値に、カウンタを進める
    G-->>S: 最初の値 5、予約した数 3
    S->>G: 行を挿入する (5)
    S->>G: 行を挿入する (6)
    S->>G: 行を挿入する (7)
    Note over S,G: 例: 明示した値での挿入 (現在のカウンタは 8)
    S->>G: 行を挿入する (20 を明示)
    G->>G: 明示した値がカウンタ以上なので、カウンタをその次の値に進める
```
