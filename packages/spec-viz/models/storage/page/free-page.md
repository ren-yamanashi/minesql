---
from:
  - 011_storage/002_page/tablespace_page.md#ページの解放
---

```mermaid
flowchart TD
    A["segment の<br/>ページを<br/>解放する"] --> B{"extent 記述子の<br/>free bit が<br/>既に空きか"}
    B -- "はい" --> E["エラーを記録して<br/>解放しない"]
    B -- "いいえ" --> F["free bit を戻す"]
    F --> K{"解放するページ"}
    K -- "frag ページ" --> G["inode の配列から<br/>外す"]
    G --> G2{"その extent の<br/>全ページが<br/>空いたか"}
    G2 -- "はい" --> FR["FREE リストへ<br/>返却する"]
    K -- "専有する extent のページ" --> L{"貸し出した<br/>extent か"}
    L -- "いいえ" --> L1{"その extent の<br/>全ページが<br/>空いたか"}
    L1 -- "はい" --> FR
    L -- "はい" --> L2{"記述子ページ<br/>以外が全て<br/>空いたか"}
    L2 -- "はい" --> FF["FREE_FRAG<br/>リストへ<br/>返却する"]
```
