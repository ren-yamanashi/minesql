---
from:
  - 011_storage/002_page/tablespace_page.md#ファイルの伸長
at: undo テーブルスペースは、上の規則で決まる幅と
---

```mermaid
flowchart TD
    U["undo<br/>テーブルスペースを<br/>伸ばす (undo 用の<br/>幅の初期値は<br/>16 MiB)"] --> T{"前に<br/>伸ばしてから<br/>100 ミリ秒<br/>未満か"}
    T -- "はい" --> D{"幅が<br/>16 × 16 MiB<br/>= 256 MiB に<br/>達しているか"}
    D -- "いいえ" --> D2["幅を 2 倍にする"]
    T -- "いいえ" --> H{"幅が<br/>16 MiB より<br/>大きいか"}
    H -- "はい" --> H2["幅を半分にする<br/>(16 MiB より<br/>小さくしない)"]
```
