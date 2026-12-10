---
from:
  - 007_acl/acl.md#初期アカウント
outside:
  I: dictionary
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    B{"初回の起動か"} -- "はい" --> I["起動時の初期化<br/>(ディクショナリテーブルと<br/>minesql スキーマの作成)"]
    B -- "いいえ" --> N["初期アカウントを作らない"]
    I --> G["パスワードを乱数で生成する<br/>(12 文字)"]
    G --> L["ログに出す:<br/>A temporary password is generated for root@%: <パスワード>"]
    L --> C["CREATE USER 'root'@'%'<br/>IDENTIFIED BY '生成したパスワード'<br/>を実行する"]
    C --> GR["GRANT ALL PRIVILEGES ON *.*<br/>TO 'root'@'%'<br/>WITH GRANT OPTION<br/>を実行する"]
```
