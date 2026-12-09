---
from:
  - 008_prepare/prepare.md#名前解決コンテキスト
---

```mermaid
classDiagram
    class 名前解決コンテキスト {
        FROM に並んだテーブルの一覧
    }
    名前解決コンテキスト --> "0..1" 名前解決コンテキスト : 外側のコンテキストを指す
```
