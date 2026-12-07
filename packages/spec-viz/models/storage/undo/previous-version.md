---
from:
  - 011_storage/006_undo/undo_log.md#Consistent Read
at: 挿入の undo ログレコードに達したときは
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    A{"ロールバック<br/>ポインタが<br/>挿入 undo ログを<br/>指しているか"}
    A -- "はい" --> N["1 つ前の版はない<br/>(undo ログレコード<br/>を読まない)"]
    A -- "いいえ" --> R["undo ログレコード<br/>を読む"]
    R --> T{"undo ログレコード<br/>のテーブル ID が、<br/>テーブルの ID と<br/>違うか (テーブルを<br/>作り直した後)"}
    T -- "はい" --> N2["1 つ前の版はない"]
    T -- "いいえ" --> Y["今の版の写しに<br/>undo ログレコード<br/>の値を当てて、<br/>1 つ前の版を作る<br/>(種類ごとの表)"]
```
