---
from:
  - 006_dictionary/data_dictionary.md#構成要素
  - 006_dictionary/data_dictionary.md#ディクショナリクライアント
---

```mermaid
classDiagram
    class 内部セッション
    class ディクショナリクライアント
    class オブジェクトキャッシュ
    class ディクショナリオブジェクト
    内部セッション "1" *-- "1" ディクショナリクライアント
    ディクショナリクライアント "1" o-- "0..*" ディクショナリオブジェクト : 使用中
    オブジェクトキャッシュ "1" o-- "0..*" ディクショナリオブジェクト : 保持する
```
