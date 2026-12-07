---
from:
  - 006_dictionary/data_dictionary.md#ディクショナリテーブル
at: テーブルは主キーを必ず持ち
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A["PRIMARY KEY のない CREATE TABLE (MineSQL)"] --> E["エラーにする"]
```
