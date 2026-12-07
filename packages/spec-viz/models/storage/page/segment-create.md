---
from:
  - 011_storage/002_page/tablespace_page.md#segment
at: ストレージエンジンは、segment を作るときに
---

```mermaid
flowchart TD
    A["segment を作る"] --> B{"空きのある inode ページがあるか"}
    B -- "いいえ" --> C["frag ページを 1 つ確保し、inode ページにして空きありのリストへ追加する"]
    B -- "はい" --> D
    C --> D["inode を確保する"]
    D --> E["FSP ヘッダーの segment ID を振り、1 進める"]
    E --> F["最初のページを割り当てる"]
    F --> G{"割り当てられたか"}
    G -- "いいえ" --> H["確保した inode を未使用に戻す"]
    G -- "はい" --> W["segment header を、segment を使う構造のページに書く (B+Tree ではルートページのページヘッダーに 2 つ)"]
```
