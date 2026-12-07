---
from:
  - 011_storage/002_page/tablespace_page.md#ページの解放
---

```mermaid
flowchart TD
    A["segment のページを解放する"] --> B{"extent 記述子の free bit が既に空きか"}
    B -- "はい" --> E["エラーを記録して解放しない"]
    B -- "いいえ" --> F["free bit を戻す"]
    F --> K{"解放するページ"}
    K -- "frag ページ" --> G["inode の配列から外す"]
    G --> G2{"その extent の全ページが空いたか"}
    G2 -- "はい" --> FR["FREE リストへ返却する"]
    K -- "専有する extent のページ" --> L{"貸し出した extent か"}
    L -- "いいえ" --> L1{"その extent の全ページが空いたか"}
    L1 -- "はい" --> FR
    L -- "はい" --> L2{"記述子ページ以外が全て空いたか"}
    L2 -- "はい" --> FF["FREE_FRAG リストへ返却する"]
```
