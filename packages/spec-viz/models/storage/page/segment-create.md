---
from:
  - 011_storage/002_page/tablespace_page.md#segment
at: ストレージエンジンは、segment を作るときに
---

```mermaid
flowchart TD
    A["segment を作る"] --> B{"空きのある<br/>inode ページが<br/>あるか"}
    B -- "いいえ" --> C["frag ページを<br/>1 つ確保し、<br/>inode ページに<br/>して空きありの<br/>リストへ追加する"]
    B -- "はい" --> D
    C --> D["inode を確保する"]
    D --> E["FSP ヘッダーの<br/>segment ID を<br/>振り、1 進める"]
    E --> F["最初のページを<br/>割り当てる"]
    F --> G{"割り当てられたか"}
    G -- "いいえ" --> H["確保した<br/>inode を<br/>未使用に戻す"]
    G -- "はい" --> W["segment<br/>header を、<br/>segment を<br/>使う構造の<br/>ページに書く"]
```
