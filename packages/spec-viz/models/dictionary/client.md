---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリクライアント
  - 006_dictionary/data_dictionary.md#構成要素
---

```mermaid
classDiagram
    class ディクショナリクライアント {
        使用中のディクショナリオブジェクトの一覧
    }
    class ディクショナリオブジェクト
    ディクショナリクライアント "1" o-- "0..*" ディクショナリオブジェクト : 使用中 (ステートメントの終わりに解放する)
```
