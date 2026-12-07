---
from:
  - 011_storage/002_page/tablespace_page.md#ページの割り当て
at: FREE_FRAG リストが空なら
---

```mermaid
flowchart TD
    A["frag ページを払い出す"] --> B{"FREE_FRAG リストは空か"}
    B -- "はい" --> C["FREE リストから extent を 1 つ取り、FREE_FRAG へ遷移させる"]
    B -- "いいえ" --> D
    C --> D["FREE_FRAG の extent から frag ページを払い出す"]
```
