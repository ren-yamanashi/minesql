---
from:
  - 011_storage/002_page/tablespace_page.md#extent と空きの管理
---

```mermaid
flowchart LR
    B["base node<br/>(FSP ヘッダーか inode に置く)"]
    N1["extent 記述子の node"]
    N2["extent 記述子の node"]
    N3["extent 記述子の node"]
    B -- "先頭のアドレス" --> N1
    B -- "末尾のアドレス" --> N3
    N1 -- "次のアドレス" --> N2
    N2 -- "前のアドレス" --> N1
    N2 -- "次のアドレス" --> N3
    N3 -- "前のアドレス" --> N2
```
