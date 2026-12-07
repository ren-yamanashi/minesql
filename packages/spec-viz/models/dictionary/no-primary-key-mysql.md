---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
at: テーブルは主キーを必ず持ち
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A["PRIMARY KEY のない CREATE TABLE (MySQL)"] --> B{"NULL を許さない<br/>UNIQUE キーがあるか"}
    B -- "ある" --> C["そのキーを主キーに昇格させる"]
    B -- "ない" --> D["行 ID の隠しクラスタ化インデックスを作る"]
```
