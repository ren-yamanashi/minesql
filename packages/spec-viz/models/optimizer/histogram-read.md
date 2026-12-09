---
from:
  - 009_optimizer/optimizer.md#ヒストグラム
at: プリペアは、テーブルを開くたびに
---

```mermaid
sequenceDiagram
    participant P as プリペア
    participant D as ディクショナリクライアント
    participant T as 開いたテーブル
    Note over P: テーブルを開くたびに
    P->>D: そのテーブルのカラムの統計を取得する (取得の間、カラムの統計の共有のメタデータロックを持つ)
    D-->>P: カラムの統計
    P->>T: 取得したヒストグラムの写しを渡す
```
