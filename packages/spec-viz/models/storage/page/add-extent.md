---
from:
  - 011_storage/002_page/tablespace_page.md#ページの割り当て
at: 新しい extent を専有する前に
---

```mermaid
flowchart TD
    A["segment に extent を足す"] --> B{"segment の FREE リストに extent があるか"}
    B -- "はい" --> U["その extent を使う"]
    B -- "いいえ" --> L{"FREE_FRAG リストに貸せる extent (記述子ページを含み、記述子ページ以外が全て空き) があるか"}
    L -- "はい" --> LS["その extent を segment に貸す (FREE_FRAG から貸し出しへ)"]
    L -- "いいえ" --> F{"テーブルスペースの FREE リストは空か"}
    F -- "いいえ" --> T["FREE リストの extent を専有する (FREE から専有へ)"]
    F -- "はい" --> FL["fill で extent 記述子を初期化して FREE リストを補う"]
    FL --> F2{"FREE リストに extent ができたか"}
    F2 -- "はい" --> T
    F2 -- "いいえ" --> E["割り当てはエラーになる"]
```
