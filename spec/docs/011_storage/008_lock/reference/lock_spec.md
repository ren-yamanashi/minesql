# ロックの詳細仕様 (MySQL との対応)

- [lock.md](../lock.md) の論理モデルに対する、MySQL のソースとの対応
- MySQL 8.4 (commit `aa461240`) の `storage/innobase/lock`、`storage/innobase/include/lock0*.h`、`storage/innobase/row/row0sel.cc`、`storage/innobase/row/row0ins.cc` を参照
- 実装時の参照資料で、論理モデルと食い違う場合は論理モデルを正とする

## 論理モデルの主張とソースの対応

### 行ロック

- モードの一覧 (IS、IX、S、X、AUTO-INC): [lock0types.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0types.h#L54-L63)
- 行に取るのは S と X で、テーブルの S と X は `LOCK TABLES` のため: [lock0priv.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0priv.h#L586-L590)
- モードの互換性の表と強さの表: [lock0priv.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0priv.h#L593-L616)
- 4 つの種類と、待っている印: [lock0lock.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0lock.h#L949-L983)
- 種類ごとの衝突の規則と、supremum の扱い: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L553-L640)
- 行ロックのハッシュはページ ID で引く: [lock0lock.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0lock.h#L1070-L1075)
- 行ロックのオブジェクトはページ ID とビットの数を持ち、直後にビットマップを置く: [lock0priv.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0priv.h#L83-L95)
- ラッチの区画の数 (512): [lock0latches.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/lock0latches.h#L165)
- 同じトランザクションのロックとは衝突せず、モードが両立すれば衝突しない: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L563-L566)
- 種類ごとの待つかの規則 (supremum とギャップロックは挿入意図でなければ待たない、挿入意図ロックは誰も待たない): [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L579-L616)
- 待っている X を追い越す規則: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L618-L640)
- 上端レコードの行ロックは、ギャップの印を外して持つ: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1548-L1560)

### 暗黙のロック

- クラスタ化インデックスのレコードのトランザクション ID で判定する: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5311-L5316)
- セカンダリインデックスはページの最大のトランザクション ID で先に判定する: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1001-L1021)
- セカンダリインデックスのレコードを進行中のトランザクションが変えたかを、古いバージョンをたどって調べる: [row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L496-L519)、[row0vers.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0vers.cc#L232-L283)
- 通常の行ロック (排他のレコードロック) への変換: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5284-L5293)
- 暗黙のロックを通常の行ロックに変える例の手順 (進行中のトランザクションの付与済みの X のレコードロックを作る): [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5284-L5293)
- 持ち主が十分に強い行ロックを持っていれば、暗黙のロックを変えるときに足さない: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5284-L5291)

### ロックの付け替えとギャップロックの継承

- 再編成: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2597)
- 分割 (右、左)、マージ (右、左)、ルートの持ち上げ: [右の分割](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2932)、[右のマージ](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2957)、[ルートの持ち上げ](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2990)、[左の分割](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3033)、[左のマージ](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3052)
- 更新で置き換わるレコードの行ロックを infimum に置いて戻す: [置く](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3221)、[戻す](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3244)
- 挿入したレコードが次のレコードのロックを受け継ぐ: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3163-L3184)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2514-L2532)
- 外れるレコードの行ロックを次のレコードが受け継ぐ: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3189)
- 挿入意図ロックを除き、待っているロックも付与済みとして受け継ぐ: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2454-L2510)
- 受け継ぐときに元の待機キューを先頭から読む: [外れるとき](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2499-L2508)、[挿入するとき](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2524-L2532)
- 外れるレコードの行ロックを待っていたトランザクションの待ちを終える: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L3189-L3213)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2034-L2048)
- READ COMMITTED で制約の検査のロックを受け継ぐ印: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2444-L2452)、[trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L558)
- ギャップロックを省く分離レベル (READ UNCOMMITTED、READ COMMITTED): [trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L1113-L1119)

### 待機キューと待ちスロット

- 待っている行ロックは末尾に、付与済みの行ロックは先頭に入れる: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1204-L1228)
- ビットがすべて下りた行ロックを使い直すときに先頭へ移す: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1562-L1607)
- 付与できないロックを待っているロックとして作る: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5190-L5200)
- 待つスレッドはページのラッチを解放してから止まる: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L706-L711)
- 待ちスロットの数はサーバーのスレッド数の上限と同じ: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L309-L318)
- 待ちスロットが持つ待ち始めた時刻と待ちの上限: [srv0srv.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/srv0srv.h#L1238-L1254)
- 待ちの上限 (セッションのシステム変数、既定 50 秒): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L1088-L1092)
- 上限を越えたときはステートメントだけを戻す (トランザクション全体を戻す設定は既定で無効): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L2140-L2146)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22411-L22415)

### バックグラウンドスレッド

- 1 秒ごとの周回、上限の確認、検出と重みの計算: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1432-L1458)
- 新しい待ちの関係ができるとバックグラウンドスレッドを起こす: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L186-L188)
- 検出を切る設定 (既定は検出する): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L22697-L22701)、[lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1423-L1426)
- デッドロックをエラーログに出す設定 (既定は出さない): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23276-L23278)
- 待ちの相手を 1 つ記録し、スナップショットを使用中の待ちスロットから取る: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L562-L598)
- 待ちのグラフは各節点から出る辺が 1 本以下で、相手がスナップショットにいなければ辺を引かない: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L650-L690)

### 重み

- 待たせている相手の重みを合計して公開する: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1362-L1373)
- 長く待っているトランザクションの初めの重みを大きくする: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L599-L631)
- 初めの重み (1、長く待っていれば min(n, 10^9 / n)、長く待つの判定は予約番号 + 2n < 予約の総数): [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L607-L648)
- 葉から順に足し上げる: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L834-L856)
- 輪の中の重みは公開しない: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L886-L910)
- トランザクションの開始時の重みは 0: [trx0trx.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/trx/trx0trx.cc#L1381)
- 犠牲者の重みを 0 とし、道として足し上げ直す: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1078-L1107)

### AUTO_INCREMENT のカウンタのミューテックス

- ロックのモード (0〜2、起動時だけ、既定 2): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L23133-L23142)
- モードごとの取り方 (2 はミューテックスだけ、1 は INSERT と REPLACE だけミューテックス): [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L8921-L8973)
- 値を予約する間だけミューテックスを持つ: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L19868-L19887)、[ha_innodb.cc (解放)](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L20039-L20040)
- 明示した値でカウンタを進めるときも同じミューテックスを持つ: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L8989-L9003)

## 処理の流れの主張とソースの対応

### 行ロックの要求

- 速い経路 (行ロックがなければ作る、自分の同じ種類の 1 つだけならビットを立てる): [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1631-L1705)
- 十分に強いロックの判定 (最初の待っているロックで止める、種類の含み、supremum は種類を問わない): [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L782-L810)
- ネクストキーロックの要求で、レコードロックを持てばギャップロックだけを足す: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1722-L1745)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1800-L1818)
- 衝突すれば待っている行ロックを作り、待ちの相手を記録する: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1820-L1848)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1459-L1484)
- 暗黙のロックで足りれば作らず、追い越したときは作る: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1849-L1857)
- 衝突の検査は待機キューの最初の待つ必要のあるロックを相手にする: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L902-L923)
- 変更の前の検査は暗黙のロックで足りる要求として呼ぶ: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5384-L5385)

### ロック読み取りと更新・削除の探索

- サーバーが渡すモード: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L1241-L1243)
- 範囲との関係で種類を選ぶ: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5220-L5232)
- 一意なキーの等値検索ではギャップを守らない: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L4291-L4312)
- 削除マークつきのレコードで、READ COMMITTED では行ロックを解放し、クラスタ化インデックスの一意なキーの等値検索では止まる: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5398-L5423)
- supremum のネクストキーロック: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5021-L5029)
- セカンダリインデックスから引いたクラスタ化インデックスのレコードのレコードロック: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L3264-L3276)
- READ COMMITTED ではギャップを守らず、等値検索でキーが一致しないレコード、逆順の走査を始めるときの次のレコード、supremum にはロックを取らない: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5144-L5148)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L4906-L4917)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L4308)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5021)
- 前の行を読む操作は一致の判定なしで読むので、逆順の等値検索が着いたキーの一致しないレコードには、ほかのレコードと同じ基準でロックを取る: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10875-L10881)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5138-L5243)、[row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L4272-L4318)
- WHERE に合わなかったレコードの行ロックの解放: [ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10254-L10265)、[trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L1131)、[sql_update.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/sql_update.cc#L885-L888)
- READ COMMITTED で、待ってから得た行ロックを解放しない: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5288-L5296)
- UPDATE の semi-consistent read: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5237-L5281)、[ha_innodb.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/handler/ha_innodb.cc#L10281-L10290)、[handler.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/sql/handler.h#L5867-L5890)

### ステートメントごとに取るロック

- 表の各行は、上の「ロック読み取りと更新・削除の探索」と下の「挿入」の対応に従う

### 挿入

- 次のレコードに対する挿入意図の衝突の検査: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5139)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5195-L5200)
- 待ちの後に、待っていたインデックスへの挿入をやり直す: [row0mysql.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0mysql.cc#L1582-L1607)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L3602-L3606)
- クラスタ化インデックスの重複の検査 (S のレコードロック、重複を許す文では X): [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2232-L2236)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L2267-L2270)
- セカンダリインデックスの重複の検査 (一致したレコードにネクストキーロック、次のレコードにギャップロック、重複を許す文では X のネクストキーロック): [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1978)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1993-L2037)
- 外部キーの検査: [supremum](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1610-L1616)、[削除マークつき](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1628-L1635)、[一致](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1644-L1649)、[一致なし](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1706-L1710)
- 外部キーの検査は、削除マークつきの一致の後に次のレコードへ進む: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1633-L1642)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1727)
- READ COMMITTED の外部キーの検査はギャップと supremum を守らない: [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1449-L1450)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1609-L1611)、[row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1706-L1710)
- 重複の検査のギャップの扱いは分離レベルによらない (ディクショナリテーブルでだけ省く): [row0ins.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0ins.cc#L1967)

### ロック待ちとデッドロックの検出

- 待ちのスナップショットと待ちの関係: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L562-L578)、[lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1265)
- 犠牲者の選び方 (重さ、同じなら輪を閉じた方): [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L917)、[lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L948-L952)、[lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L776-L784)
- 重さ (戻していない undo ログレコードの数と、待っているものを含む行ロックの数の和): [trx0trx.h](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/include/trx0trx.h#L1248-L1254)
- ビットがすべて下りた行ロックが、トランザクションの行ロックの一覧に残る: [待ちを取り消すとき](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2034-L2050)、[付け替えるとき](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L1583-L1596)
- 犠牲者に戻す印を付ける: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L690-L699)
- 待ちを打ち切るときと犠牲者を選んだときに、待っている行ロックを外して付与を試す: [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L495-L497)、[lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L701)、[lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5831-L5845)
- 探索の手順 (色を付けて辿り、今の色に戻れば輪の候補、前の色で終える): [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1265-L1315)
- 候補の確認 (待ちスロットの予約番号が同じ、まだ待っている): [lock0wait.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0wait.cc#L1164-L1236)

### ロック待ちの後の再開

- 待つ前にカーソルの位置を保存して mini-transaction をコミットし、待ちの後に戻して読み直す: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5924-L5960)
- READ COMMITTED で同じレコードに戻れなければ、新しく取った行ロックの控えを消す: [row0sel.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/row/row0sel.cc#L5962-L5981)
- カーソルの位置の保存 (キーのコピーとページの変更回数): [btr0pcur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0pcur.cc#L42)
- カーソルの位置の復元 (ページの変更回数が同じなら楽観的に、違えばキー以下を探し直す): [btr0pcur.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/btr/btr0pcur.cc#L147-L294)

### ロックの解放と付与

- トランザクションの終わりの解放: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L5904)
- 重みの順の付与と、付与を試す相手の限定: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2129-L2179)
- 付与の候補 (待ちの相手が解放したトランザクション、犠牲者を除く) と並べ方 (重みが 1 より大きいものを降順で安定に、その後に 1 以下を列の順): [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2129-L2218)
- 付与済みのロックとだけ比べ、付与すれば先頭へ移し、衝突すれば待ちの相手を更新する: [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2219-L2242)
- 比べる順 (もとから付与済みを古い順、次にこの手順で付与したもの): [lock0lock.cc](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/storage/innobase/lock/lock0lock.cc#L2080-L2101)
