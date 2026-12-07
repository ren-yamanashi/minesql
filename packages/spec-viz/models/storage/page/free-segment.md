---
from:
  - 011_storage/002_page/tablespace_page.md#ページの解放
at: B+Tree を消すときは
---

```mermaid
flowchart TD
    A["B+Tree を消す: リーフの segment、次にブランチの segment を解放する"] --> S1["1 回の操作で、1 extent か frag ページ 1 つを解放する"]
    S1 --> S2{"segment が全部空になったか"}
    S2 -- "いいえ" --> S1
    S2 -- "はい" --> S3["inode を未使用に戻す"]
    S3 --> S4{"inode ページの全ての inode が未使用に戻ったか"}
    S4 -- "はい" --> S5["その inode ページも解放する"]
    S4 -- "いいえ" --> N{"ブランチの segment がまだ残っているか"}
    S5 --> N
    N -- "はい" --> S1
```
