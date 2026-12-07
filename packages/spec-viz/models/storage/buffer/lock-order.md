---
from:
  - 011_storage/003_buffer/buffer_pool.md#ブロック
at: ストレージエンジンは、バッファプールを守るミューテックスとロック
---

```mermaid
flowchart LR
    A["LRU リスト"] --> B["ページテーブル"]
    B --> C["ブロック"]
    C --> D["フリーリスト"]
    D --> E["フラッシュリスト"]
```
