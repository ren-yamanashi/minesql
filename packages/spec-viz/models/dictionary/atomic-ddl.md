---
from:
  - 006_dictionary/data_dictionary.md#原子的な DDL の手順
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    A["準備: ファイルや B+Tree を作り、取り消しに要る記録を DDL ログに書く"] --> B["実行: インデックスの構築など"]
    B --> C["コミット: ディクショナリテーブルの変更を確定する"]
    C --> D["後始末: DDL ログを再生して不要になったものを片付ける"]
```
