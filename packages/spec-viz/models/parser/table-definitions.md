---
from:
  - 005_parser/sql_parser.md#ステートメントのノード
---

```mermaid
classDiagram
    class Create["CREATE TABLE"] {
        IF NOT EXISTS の印
        テーブル名
    }
    class Column["カラムの定義"] {
        カラム名
        型 #40;VARCHAR#40;n#41;、INT、VARBINARY#40;n#41;#41;
        属性 #40;NOT NULL、PRIMARY KEY、UNIQUE、AUTO_INCREMENT#41;
    }
    class Index["インデックスの定義"] {
        種類 #40;通常、一意、主キー#41;
        インデックス名 #40;省けば空#41;
        カラム名の並び
    }
    class Foreign["外部キーの定義"] {
        制約の名前 #40;省けば空#41;
        カラム名の並び
        参照先のスキーマ名とテーブル名
        参照先のカラム名の並び
        更新時と削除時の規則
    }
    class Change["変更 #40;次のどれか 1 つ#41;"] {
        カラムの変更: カラム名
        カラムの削除、外部キーの削除、主キーの削除: それぞれの名前
        インデックスの削除、制約の削除: それぞれの名前
        テーブル名の変更: 新しいテーブル名
        カラム名の変更: 変更前と変更後のカラム名
    }
    class Alter["ALTER TABLE"] {
        テーブル名
        ALGORITHM と LOCK の値 #40;省けば空#41;
    }
    Create *-- Column : カラムの定義の並び
    Create *-- Index : インデックスの定義の並び
    Create *-- Foreign : 外部キーの定義の並び
    Column --* Change : カラムの追加、カラムの変更
    Index --* Change : インデックス・一意キー・主キーの追加
    Foreign --* Change : 外部キーの追加
    Change --* Alter : 変更の並び
```
