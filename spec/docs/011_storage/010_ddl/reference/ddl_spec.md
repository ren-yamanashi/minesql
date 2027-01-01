# DDL の詳細仕様 (MySQL との対応)

- [ddl.md](../ddl.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/log/log0ddl.cc`、`storage/innobase/handler/handler0alter.cc`、`storage/innobase/ddl`、`storage/innobase/row/row0log.cc`、`sql/sql_table.cc` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### DDL ログ

- 記録の種類 (8 つ): [log0ddl.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0ddl.h#L45-L75)
- 記録が持つ値: [log0ddl.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/log0ddl.h#L196-L222)
- テーブルの削除の記録 (B+Tree の解放) は DDL のトランザクションで、作成の記録は別のトランザクションで書いて DDL のトランザクションで消す: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L889-L913)
  - 別のトランザクションを内部で作る: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1130-L1132)
  - ファイルの名前の変更は別のトランザクションで書き、DDL のトランザクションで消す: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1098-L1112)
  - 内部形式の名前の変更と、内部形式の破棄も同じ: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1319-L1342)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1388-L1409)
  - 動的メタデータの控えの削除は DDL のトランザクションで書く: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1264-L1278)
  - 控えの削除の再生: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1840-L1847)
- 記録の ID の大きい順に再生する: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L644-L647)
- DDL の後はそのスレッドの記録だけを再生し、起動時はすべてを再生する: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1941-L1976)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1978-L1990)
- サーバーはコミットかロールバックの後に再生を指示し、失敗でステートメントを失敗にしない: [handler.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.h#L2281-L2292)、[sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L3815-L3817)、[sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L3851-L3860)
- 再生の中身をエラーログに出す設定 (既定は出さない): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23327-L23330)
- 隠しテーブルの欄と、主キー (id) とスレッドの ID のインデックス: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L13260-L13276)
- 記録の ID は AUTO_INCREMENT のカウンタをミューテックスの下で 1 進めた値: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L841-L851)
- 全件を ID の大きい順に読む (末尾から前へ辿る): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L633-L670)
- 種類ごとの分岐: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1612-L1660)
- B+Tree の解放 (テーブルスペースがなければ何もしない、インデックス ID が合えば解放する): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1661-L1693)、[btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L1036-L1047)
- ファイルの削除: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1695-L1756)
- ファイルの名前の変更 (old から new へ、テーブルスペースがなければ何もしない): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1758-L1784)、[fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L9818-L9833)
- 名前の変更では、記録の old に変更後、new に変更前の名前を入れる: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L5231-L5232)、[dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L1603)
- 動的メタデータの控えの削除: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1840-L1847)
- 内部形式の名前の変更 (起動時は何もしない): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1849-L1856)
- 内部形式の破棄 (new_file_path にテーブルの名前、起動時は何もしない): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1909-L1918)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1418-L1440)
- 書くトランザクション (削除では DDL のトランザクション、作成では別のトランザクションで挿入して DDL のトランザクションが消す): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L859-L924)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L967-L1020)
- 名前の変更と内部形式の破棄は常に別のトランザクションで挿入する: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1071-L1123)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1319-L1349)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1388-L1416)
- 起動時の再生と DDL の後の再生は、1 件ごとに記録を消す (まとめての再生は冪等でない): [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1480-L1515)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1517-L1560)
- 記録の削除は別のトランザクションでコミットする: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1575-L1610)
- CREATE TABLE の記録の順 (ファイルの削除、内部形式の破棄、B+Tree の解放): [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L2756-L2782)、[dict0crea.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0crea.cc#L443)
- DROP TABLE の記録の順 (動的メタデータの控えの削除、ファイルの削除): [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L4084-L4097)
- DDL のコミットかロールバックの後の再生は、再生の結果を見ずに、再生した記録をすぐ消す: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1517-L1562)、ファイルの削除の再生は、失敗をエラーログに出すだけ: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1695-L1756)、[row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L3704-L3730)
- 起動時の再生は、再生が失敗を返せば止まるが、MineSQL が持つ種類の記録の再生は失敗を返さないので、失敗した記録も消す: [log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1480-L1515)、[log0ddl.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/log/log0ddl.cc#L1612-L1659)

### DDL のトランザクション

- 開始したときに ID を払い出す: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1401-L1408)
- コミットで redo ログを同期する: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1797-L1799)

### 方式の判定

- InnoDB が扱う変更の集合 (作り直しの有無、INSTANT で許すもの): [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L121-L175)
- 型の変更は INPLACE にできない: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1003-L1018)
- 外部キーの追加は、外部キーの検査が有効なら INPLACE にできない: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1020-L1027)
- 外部キーの削除は、テーブルを作り直さず、定義だけを書き換える: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L164-L166)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6786-L6795)
- VARCHAR の長さの変更が INPLACE にならない条件: [field.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/field.cc#L153-L183)
  - 定義の長さだけを書き換える: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6557-L6565)
- `ADD COLUMN` / `DROP COLUMN` が INPLACE に回る条件と、`ALGORITHM=INSTANT` のときのエラー: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1040-L1097)
  - カラムの数は、INSTANT で消したカラムを含めて数える: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1060-L1069)、[dict0dd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dd.cc#L3662-L3672)、[rem0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/rem0types.h#L55-L56)
- 主キーに昇格する UNIQUE キーの追加と、昇格した UNIQUE キーの削除を、主キーの追加と削除として扱う: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L12695-L12748)
  - 主キーの削除だけなら INPLACE にしない: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1119-L1127)
- 外部キーが参照するカラムの名前の変更は INSTANT にしない: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L777-L806)
- 削除マークが付いたレコードが残るテーブルは空とみなさない (ルートページがレコードを持たないときだけ空): [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1054-L1059)、[btr0btr.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0btr.cc#L2819-L2827)
- INSTANT で消したカラムを除いたカラムの数が上限を超える変更は、INPLACE にせず、テーブルの作成でエラーにする: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L980-L988)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L13799-L13801)
- 主キーを 2 つ指定するとエラーにする: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L8405-L8409)
- COPY でしかできない変更が 1 つでもあれば INPLACE にしない: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1003-L1018)
  - テーブルを作り直す変更が 1 つでもあれば作り直す: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L946)
    - `ADD COLUMN` と `DROP COLUMN` は、テーブルを作り直す変更に数える: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L127-L137)
- `ALGORITHM=COPY` では、ストレージエンジンに方式を尋ねない: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17548-L17549)
  - `ALGORITHM=INSTANT` で INSTANT にできないときのエラー: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17628-L17637)
  - `ALGORITHM=INPLACE` で COPY でしかできないときのエラー: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17685-L17693)
  - `ALGORITHM=INPLACE` でも、INSTANT でできる `RENAME COLUMN` は INSTANT で行う: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1099-L1103)、[sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17667-L17684)
- COPY で行う前に、外部キーのカラムと、他のテーブルの外部キーが参照するカラムの変更を検査する: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L15687-L15838)、[sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17727)
  - 名前の変更と、定義が等しくない変更を見つける: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L15607-L15664)

### INSTANT

- `ADD COLUMN` と `DROP COLUMN` では、行バージョンを 1 つ進める: [dict0inst.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0inst.cc#L252-L258)
- `RENAME COLUMN` では、行バージョンを進めない: [dict0inst.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0inst.cc#L206-L218)
- 追加したカラムの既定値を定義に控える: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L4229-L4231)、[dict0dd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dd.cc#L2396-L2411)
  - `DEFAULT` のないカラムでは、型の暗黙の既定値を定義に持つ: [default_values.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/default_values.cc#L225-L231)
- 今の行バージョンより古いレコードの更新で、値がレコードにないカラムの更新と大きさの変わる更新は、その場で書き換えない: [row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L358-L433)、[btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L3548-L3556)
  - 書き直すレコードには、控えた既定値を書く: [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L3443-L3481)、[btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L3598-L3600)
  - その場の書き換えは、更新するカラムだけを書き、レコードの行バージョンの印を保つ: [row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L473-L547)
  - 書き直すレコードには、今の行バージョンで見えないカラム (INSTANT で消したカラム) の値を書かない: [rem0rec.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/rem/rem0rec.cc#L940-L962)
  - 主キーを変える更新は、削除マークと挿入で行う: [row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L3115-L3130)
- 作り直したテーブルと、新しく作るテーブルは、行バージョンが 0 で始まる: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L4771-L4775)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L11720-L11725)

### INPLACE と行ログ

- 準備、本体、コミットの段: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1439)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1563)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1599)
- 準備で行ログを割り当てる: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L4966)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L4994)
- インデックスの作成中は、DML がそのインデックスへの変更を行ログに書く: [row0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/row0log.ic#L48-L56)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2896)
- テーブルの作り直し中は、クラスタ化インデックスへの変更を行ログに書く: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2361-L2362)、[row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L2919)
- ロールバックで戻した変更も行ログに書く: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L327-L334)
- メモリのブロックを一時ファイルに書き、上限に達すると失敗する: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L360-L370)、[row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L490-L494)
- 上限 (既定 128 MiB) と、ブロックの大きさ: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22762-L22770)
- インデックスの作成では構築の後に適用する: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1988-L1990)
- 作り直しでは本体の段とコミットの段で適用する: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6257-L6260)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6987-L6990)
- 適用の前にダーティーページを書き出す: [ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L77-L81)
- インデックスの作成の状態 (完了、作成中、中止、中止して削除済み): [dict0mem.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0mem.h#L1636-L1655)
  - 構築の途中で失敗すると、作成中のインデックスに破損の印を付けて中止にする: [ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L305-L390)、[row0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/row0log.ic#L38-L46)
- 読み取りに使える条件: [dict0mem.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0mem.cc#L604-L619)
  - 走査で集めたエントリーをインデックスの構築の一時ファイルに書くたびに、エントリーの挿入を行ログに書いたトランザクションの最大の ID に上げる: [ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L479-L497)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1573-L1581)、[row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L279-L322)
- 使えないときのエラー (破損、定義の変更): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10694-L10726)
- DML が状態を見て B+Tree か行ログかを決める: [row0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/row0log.ic#L48-L74)
  - 破損の印が付いたセカンダリインデックスを、DML とロールバックは飛ばす: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L3625-L3629)、[row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L3214-L3216)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L1305-L1306)、[row0uins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0uins.cc#L491-L491)
  - DDL がコミットする前のインデックスで一意のキーが重なると、DML もロールバックもエラーにせず、エントリーを入れずに破損の印を付ける: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2966-L3007)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L682-L691)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L981-L996)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L1175-L1184)、DDL はコミットの段で重複のエラーにする: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L7142-L7192)
    - ロールバックで戻すエントリーが B+Tree になければ、削除マークを見ずに、一意のキーが同じエントリーを重なりとして扱う: [row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L682-L691)、[row0row.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0row.cc#L983-L995)、DML の挿入では、削除マークが付いたエントリーを重なりとして扱わない: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1870-L1906)
- 作り直しの間の DML は B+Tree に書いた後で行ログにも書く: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2560-L2566)、[btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L4354-L4356)
- ロールバックで書く記録 (挿入の取り消しは削除、更新の取り消しは更新): [row0uins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0uins.cc#L115)、[row0umod.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0umod.cc#L325-L335)
- 記録の種類の値 (0x41〜0x43、0x61〜0x62): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L61-L78)
- インデックスの作成の記録 (種類、挿入だけトランザクション ID、長さの部分の大きさ 1 か 2 バイト、エントリー): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L279-L353)
- 作り直しの削除の記録 (種類、主キーの長さの部分の大きさ、主キーとトランザクション ID とロールバックポインタ): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L527-L630)
- 作り直しの挿入・更新の記録 (主キーの定義が変わる更新だけ更新前の主キー): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L847-L945)
- 作り直しの行ログを順に適用する: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L2725-L3049)
  - 挿入の適用 (同じ行が既にあれば何もしない): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L1532-L1604)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2104-L2132)
  - 更新の適用 (主キーの値が変わるなら、削除してから挿入する): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L2005-L2368)
  - 削除の適用 (削除マークを付けずに取り除く): [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L1737-L1800)、[row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L1804-L1924)
- インデックスの作成の記録 1 件の適用: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L3174-L3381)
  - 適用に失敗すると、インデックスに破損の印を付け、状態を中止にする: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L3801-L3844)
  - 適用を終えたら、成否によらず行ログを解放する: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L3837-L3843)
  - 適用の前に失敗したときの解放: [ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L313-L343)、[row0log.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/row0log.ic#L38-L46)、準備の段で失敗したとき: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L5182-L5185)、[dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L2651-L2654)
- 本体の段の適用は行ログを解放しない: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L3059-L3094)
  - コミットの段で残りを適用した後に解放する: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6928-L7073)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6381-L6398)
  - 失敗したときの解放: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6434-L6524)
- 更新の記録に入れる更新前の主キー、トランザクション ID、ロールバックポインタ: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L847-L987)、[row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L1094-L1256)
  - 削除の記録に入れる、削除マークを付ける前の値: [btr0cur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0cur.cc#L4287-L4363)、[row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L527-L646)
  - 主キーの値を変える更新は、削除マークと挿入で行う: [row0upd.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0upd.cc#L3115-L3130)
- 上限に達したとき、インデックスの作成では破損の印を付ける: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L279-L406)
  - 作り直しでは行ログにエラーを記録する: [row0log.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0log.cc#L458-L507)
  - エラーを見る処理: [ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L466-L477)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L433-L453)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1232-L1320)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1588-L1613)、並びのマージ: [ddl0merge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0merge.cc#L397-L422)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L444-L453)

### インデックスの構築

- クラスタ化インデックスを読み、一時ファイルでマージソートして挿入する: [ddl0impl-loader.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/ddl0impl-loader.h#L41-L43)
  - 他のトランザクションの書き込みを止めないときは、準備の段で Read View を作り、走査でそこから見えるバージョンを読む: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L5007-L5010)、[ddl0par-scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0par-scan.cc#L330-L332)、[row0pread.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0pread.cc#L622-L675)
  - メモリがいっぱいになるたびと、走査の終わりに、並べ替えて一時ファイルに書く: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1421-L1586)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1195-L1213)
  - 一時ファイルの中の並びを 2 つずつ、1 つになるまでマージする: [ddl0merge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0merge.cc#L463-L528)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L2002-L2037)、[ddl0impl-merge.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/ddl0impl-merge.h#L52)
  - 集めたエントリーを並べ替えるときと、並びをマージするときに、一意のキーが重なれば重複のエラーにする: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1195-L1213)、[ddl0merge.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0merge.cc#L424-L461)
    - 各スレッドの一時ファイルをマージしながら一括ロードするときも、重なれば重複のエラーにする: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L344-L361)、[btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L1309-L1313)
    - 並びが 1 つだけの一時ファイルどうしは、並びのマージの前にも比べる: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1701-L1767)
  - 各スレッドの一時ファイルをマージしながら一括ロードする: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1769-L1839)
- 一括ロードはレベルごとにページを埋め、最後のページを上のレベルへ確定する: [btr0load.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/btr0load.h#L92-L109)
  - 終えたページへのノードポインタを親のレベルに入れる: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L939-L983)
  - 各レベルの最後のページを、下のレベルから順に確定する: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L1201-L1228)
  - 最も上のレベルのページをルートのページにコピーし、コピーの元を解放する: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L1230-L1272)
- 走査を複数のスレッドで行う: [ddl0par-scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0par-scan.cc#L103-L106)
- 構築に使うメモリの大きさとスレッドの数: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L6362-L6370)
  - エントリーを集めるメモリの大きさは、構築に使うメモリの大きさを、走査のスレッドの数と作るインデックスの数の積で割って決める: [ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L149-L199)、[ddl0par-scan.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0par-scan.cc#L101-L136)、[ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L633-L651)
- 一括ロードはページの中身を redo ログに書かない: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L317-L318)
  - ページの割り当ては、別の mini-transaction で redo ログに書く: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L320-L345)
- 一括ロードの印を redo ログに書く: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L1931)
  - 書き込みを止めて行うときは、テーブルを作り直した場合だけ書く: [ddl0builder.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0builder.cc#L2070-L2085)、[ddl0ctx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/ddl/ddl0ctx.cc#L377-L386)
- ページを埋める割合 (既定 100): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22703-L22705)
- 一時ファイルのディレクトリ、走査のスレッドの数、構築のメモリの大きさとスレッドの数の変数: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L1099-L1122)
- ディレクトリの指定がなければサーバーの一時ディレクトリに置く: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L1986-L1990)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L2461-L2465)
- 空けておく量 (割合 100 のクラスタ化インデックスはページの 1/16、それ以外は割合から): [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L398-L403)、[dict0dict.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/dict0dict.ic#L816-L818)
- 次のページに移る条件 (2 件そろうまでは移らない): [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L745-L767)
  - 割合は、リーフノードのページにも上のレベルのページにも当てる: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L756-L764)
  - スロットが増える分: [btr0load.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0load.cc#L746-L747)、[page0page.ic](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/page0page.ic#L589-L594)
- 割合の既定 100、範囲 10〜100: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22703-L22705)
- 構築に使うメモリの既定 1 MiB とスレッドの数の既定 4: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L1112-L1122)

### COPY の中間テーブル

- サーバーが印を付け、コピーし終えたら外す: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L18790)、[sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L18896)
- 印で undo ログと行ロックを省く: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L18643-L18650)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L3141-L3146)

## 処理の流れの主張とソースの対応

### テーブルの作成

- カラムの数の上限の検査: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L13799-L13801)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L14374-L14379)、[handler.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.cc#L4447-L4449)
- ファイルの削除の記録: [dict0crea.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0crea.cc#L244-L245)
- B+Tree の解放の記録: [dict0crea.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0crea.cc#L438-L444)
- 内部形式の破棄の記録: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L2777-L2783)

### テーブルの削除

- 内部形式の破棄: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L4077-L4082)、[row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L3673-L3697)
- 動的メタデータの控えの削除の記録: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L4084-L4086)
- コミットしたらファイルを消す記録: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L4096-L4097)

### テーブルの名前の変更

- ファイルの名前を元に戻す記録: [fil0fil.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/fil/fil0fil.cc#L5229-L5232)
- 内部形式の名前を元に戻す記録: [dict0dict.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/dict/dict0dict.cc#L1603)

### INPLACE

- 準備の段の前の、排他のメタデータロックへの昇格: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L13644-L13658)、[handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L1366-L1367)
- テーブルを作り直さないときの、消すインデックスの B+Tree の解放の記録: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L7259-L7263)
- 作り直したときの古いテーブルの控えの削除の記録: [handler0alter.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/handler0alter.cc#L7614-L7620)

### COPY

- 変更後の定義の作成: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17331)
- ストレージエンジンでの中間テーブルの作成: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17860-L17862)
- 行のコピー: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L17918)
- 排他のメタデータロックへの昇格: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L18023-L18024)
- 元のテーブルを別の名前に変える: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L18117-L18120)
- 中間テーブルを元の名前に変える: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L18175-L18178)
- 別の名前に変えた元のテーブルの削除: [sql_table.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_table.cc#L18311-L18312)
