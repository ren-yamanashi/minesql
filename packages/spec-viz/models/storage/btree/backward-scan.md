---
from:
  - 011_storage/004_btree/btree.md#検索
at: 前へ進む走査は
---

```mermaid
sequenceDiagram
    participant S as 前へ進む走査
    participant L as 左のリーフノード
    participant H as 手元のリーフノード
    S->>H: カーソルを前へ進め、infimum に達する
    S->>H: 永続カーソルで位置を保存し、mini-transaction をコミットする (ページラッチを解放する)
    Note over S,H: 次の mini-transaction
    S->>L: ページラッチを取る
    S->>H: ページラッチを取り、位置を復元する
    alt 復元した位置が infimum
        S->>H: 復元した位置が infimum なら、ページラッチを解放する
        S->>L: supremum にカーソルを置く
    else 復元した位置が infimum でない
        S->>L: 復元した位置が infimum でなければ、ページラッチを解放する
    end
```
