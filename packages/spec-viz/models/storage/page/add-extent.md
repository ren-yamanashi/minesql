---
from:
  - 011_storage/002_page/tablespace_page.md#ページの割り当て
at: 新しい extent を専有する前に
---

```mermaid
flowchart TD
    A["segment に<br/>extent を足す"] --> B{"segment の<br/>FREE リストに<br/>extent が<br/>あるか"}
    B -- "はい" --> U["その extent を<br/>使う"]
    B -- "いいえ" --> L{"FREE_FRAG<br/>リストに<br/>貸せる extent が<br/>あるか"}
    L -- "はい" --> LS["その extent を<br/>segment に貸す<br/>(FREE_FRAG<br/>から貸し出しへ)"]
    L -- "いいえ" --> F{"テーブルスペースの<br/>FREE リストは<br/>空か"}
    F -- "いいえ" --> T["テーブルスペースの<br/>FREE リストの<br/>extent を<br/>専有する<br/>(FREE から<br/>専有へ)"]
    F -- "はい" --> FL["fill で<br/>extent 記述子を<br/>初期化して<br/>FREE リストを<br/>補う"]
    FL --> F2{"FREE リストに<br/>extent が<br/>できたか"}
    F2 -- "はい" --> T
    F2 -- "いいえ" --> E["割り当ては<br/>エラーになる"]
```
