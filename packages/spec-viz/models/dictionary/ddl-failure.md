---
from:
  - 006_dictionary/data_dictionary.md#定義の変更 (DDL)
at: 途中で失敗したら
outside:
  R: external
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 400}}}%%
    S["DDL の SQL コマンドの途中"] --> Q{"どう止まったか"}
    Q -- "失敗した" --> R["SQL コマンドの実行がロールバックする<br/>(ディクショナリテーブルの行は<br/>トランザクションのロールバックで戻る)"]
    R --> P["ストレージエンジンに作りかけたものを、<br/>DDL ログの記録をもとに片付ける"]
    Q -- "サーバーが止まった" --> C["次の起動のクラッシュリカバリの最後に、<br/>DDL ログを再生して片付ける"]
```
