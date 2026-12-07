---
from:
  - 011_storage/002_page/tablespace_page.md#ページの割り当て
at: FREE_FRAG リストが空なら
---

```mermaid
flowchart TD
    A["frag ページを<br/>払い出す"] --> B{"FREE_FRAG<br/>リストは空か"}
    B -- "はい" --> C["FREE リストから<br/>extent を<br/>1 つ取り、<br/>FREE_FRAG へ<br/>遷移させる"]
    B -- "いいえ" --> D
    C --> D["FREE_FRAG の<br/>extent から<br/>frag ページを<br/>払い出す"]
```
