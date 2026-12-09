---
from:
  - 011_storage/002_page/tablespace_page.md#ページ
  - 011_storage/002_page/tablespace_page.md#MySQL の設計の要点
at: ストレージエンジンは、ページを書くときに
---

```mermaid
flowchart TD
    subgraph w ["ページを書く"]
        W1["ヘッダーとトレーラーに<br/>Page LSN を書く"] --> W2["チェックサムを<br/>計算し、<br/>ヘッダーと<br/>トレーラーの<br/>両方に書く"]
    end
    subgraph r ["ページを読む"]
        R1["チェックサムを照合する"] --> R2{"一致するか"}
        R2 -- "いいえ" --> R3["破損として扱う"]
    end
```
