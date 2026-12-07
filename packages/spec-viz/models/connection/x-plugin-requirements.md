---
from:
  - 002_connection/x_plugin.md#要件
  - 002_connection/x_plugin.md#MineSQL での対応範囲
drawing: tree
tags:
  doc_crud:
    - 満たさない
  doc_api:
    - 満たさない
  doc_nosql:
    - 満たさない
  kill:
    - 同じアカウントの接続に限る
  list:
    - 同じアカウントの接続に限る
  ssl:
    - クライアント証明書の検証は対象外
  user:
    - MineSQL では `minesql.user`
  query_crud:
    - 満たさない
  table:
    - 満たさない
  insert:
    - 満たさない
  find:
    - 満たさない
  update:
    - 満たさない
  delete:
    - 満たさない
  limits:
    - 満たさない
  manual:
    - 該当なし
  dump:
    - 満たさない
  perf:
    - 要件にしない
---

```mermaid
flowchart TD
    req["X Plugin の要件"]
    req --> general["一般的な要件"]
    general -.-> doc_crud["ドキュメント指向の CRUD インターフェース"]
    general -.-> doc_api["上位レベルの API によるドキュメントテーブルの作成"]
    general -.-> doc_nosql["SQL を書かないデータ保存と基本的なクエリ"]
    general --> xproto["拡張 X Protocol の実装"]
    req --> conn["接続"]
    conn --> get[" `CapabilitiesGet` による自身の機能の通知"]
    conn --> set[" `CapabilitiesSet` によるクライアントの機能の通知"]
    conn --> kill["他のセッションの kill"]
    conn --> list["特権ユーザーによる接続中のセッションの閲覧"]
    conn --> other["拡張プロトコルに対応していないクライアントの適切な処理"]
    conn --> ssl["SSL 接続"]
    req --> auth["認証"]
    auth --> challenge["チャレンジ / レスポンス型の認証"]
    auth --> user[" `mysql.user` に従う"]
    req --> query["クエリ / DML インターフェース"]
    query --> query_sql["従来の SQL ステートメントの実行"]
    query -.-> query_crud["ドキュメントモデルの CRUD コマンド"]
    query --> ok["成功時の OK メッセージと Affected Rows などのメタデータ"]
    req --> sql["SQL インターフェース"]
    sql --> sql_run["SQL ステートメントの実行"]
    req --> result["リザルトセット・インターフェース"]
    result --> rows["メタデータと行の取得"]
    result --> brief["簡略版メタデータ"]
    req -.-> table["ドキュメントテーブル・インターフェース"]
    table --> table_create["ドキュメントの保存に適したテーブルの作成"]
    table --> index_create["ドキュメントのフィールドへのインデックスの作成"]
    table --> index_drop["インデックスの削除"]
    table --> index_list["インデックスの一覧"]
    table --> table_list["ドキュメントテーブルの一覧"]
    table --> table_drop["テーブルの削除"]
    req -.-> insert["CRUD インターフェース - Insert"]
    insert --> insert_doc["ドキュメントテーブルへの JSON ドキュメントの挿入"]
    insert --> insert_id[" `_id` フィールドを識別子 (主キー) に使う"]
    insert --> insert_unique["識別子のテーブル内での一意性"]
    insert --> insert_gen["識別子が指定されない場合のプラグイン側での生成"]
    req -.-> find["CRUD インターフェース - Find"]
    find --> find_doc["式に一致する JSON ドキュメントのクエリ"]
    find --> find_result["メタデータつきのリザルトセット (0 行以上)"]
    find --> find_select["リレーショナルテーブルの SELECT"]
    req -.-> update["CRUD インターフェース - Update"]
    update --> update_doc["JSON ドキュメントの更新"]
    update --> update_row["リレーショナルテーブルのカラムの更新"]
    req -.-> delete["CRUD インターフェース - Delete"]
    delete --> delete_doc["JSON ドキュメントの削除"]
    delete --> delete_row["リレーショナルテーブルの行の削除"]
    req --> nf["非機能要件"]
    nf --> nf_auth["MySQL のユーザーアカウントで認証"]
    nf --> status["基本的なステータス監視"]
    nf -.-> limits["アカウント制限 (期限切れパスワード、ロック) への準拠"]
    nf -.-> manual["手動作成したコレクションでの CRUD (要件ではない)"]
    nf -.-> dump["mysqldump / mysql によるバックアップと復元"]
    nf -.-> perf["従来のプロトコルと同等のパフォーマンス"]
```
