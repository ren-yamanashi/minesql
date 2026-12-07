---
from:
  - 011_storage/002_page/tablespace_page.md#ページの解放
at: B+Tree を消すときは
---

```mermaid
flowchart TD
    A["B+Tree を消す:<br/>リーフの segment、<br/>次にブランチの<br/>segment を<br/>解放する"] --> S1["1 回の操作で、<br/>1 extent か<br/>frag ページ<br/>1 つを解放する"]
    S1 --> S2{"segment が<br/>全部空に<br/>なったか"}
    S2 -- "いいえ" --> S1
    S2 -- "はい" --> S3["inode を<br/>未使用に戻す"]
    S3 --> S4{"inode ページの<br/>全ての inode が<br/>未使用に<br/>戻ったか"}
    S4 -- "はい" --> S5["その inode<br/>ページも<br/>解放する"]
    S4 -- "いいえ" --> N{"ブランチの<br/>segment が<br/>まだ残っているか"}
    S5 --> N
    N -- "はい" --> S1
```
