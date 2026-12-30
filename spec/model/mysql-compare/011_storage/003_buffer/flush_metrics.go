package buffer

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
)

const ioCapacity, ioCapacityMax = 100, 200

var flushConf = mysql.Conf{"innodb_io_capacity": itoa(ioCapacity), "innodb_io_capacity_max": itoa(ioCapacityMax)}

// roundMetrics は、ページクリーナーの 1 周ごとに変わる計測値
type roundMetrics struct {
	requested, byAge, pageRate, lsnRate, pctDirty, pctLSN, flushed, sync int
}

// sample は、ある時点の計測値、LSN、ダーティーページの最初の変更の LSN
type sample struct {
	roundMetrics
	syncPages, asyncAge, margin, lsn int
	oldest                           []int
	pages                            int
	at                               time.Time
}

// round は、ページクリーナーの 1 周の直前と直後の状態
type round struct{ before, after sample }

// load は、別の接続で UPDATE を送り続け、サーバーに処理がある状態を保つ
type load struct{ s *mysql.Session }

func startLoad(m *mysql.Server, first, count int, wait float64) load {
	statements := make([]string, count)
	for i := range statements {
		statements[i] = fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id=%d; do sleep(%s)",
			string(rune('e'+i%20)), rowBytes, first+i*3, strconv.FormatFloat(wait, 'f', -1, 64))
	}
	s := m.Connect()
	s.Send(strings.Join(statements, ";"))
	return load{s}
}

func (l load) finish() {
	l.s.Receive(false)
	l.s.Close()
}

// takeSample は、LSN、ダーティーページの最初の変更の LSN、計測値を続けて読む
func takeSample(s *mysql.Session) sample {
	// 計測値を先に読むと、続けて読む間に終わった周の後の状態を、周の前の計測値と組にしてしまう
	now := sample{lsn: logStatus(s, "LSN")}
	for _, row := range s.Query("select oldest_modification from information_schema.innodb_buffer_page_lru where oldest_modification > 0") {
		now.oldest = append(now.oldest, mysql.Atoi(row[0]))
	}
	slices.Sort(now.oldest)
	now.pages = s.Status("Innodb_buffer_pool_pages_data") + s.Status("Innodb_buffer_pool_pages_free")
	raw := s.Metrics("buffer_flush_n_to_flush_requested", "buffer_flush_n_to_flush_by_age", "buffer_flush_avg_page_rate",
		"buffer_flush_lsn_avg_rate", "buffer_flush_pct_for_dirty", "buffer_flush_pct_for_lsn", "buffer_flush_adaptive_total_pages",
		"buffer_flush_sync_total_pages", "buffer_flush_sync", "log_max_modified_age_async", "log_concurrency_margin")
	now.roundMetrics = roundMetrics{
		requested: raw["buffer_flush_n_to_flush_requested"], byAge: raw["buffer_flush_n_to_flush_by_age"],
		pageRate: raw["buffer_flush_avg_page_rate"], lsnRate: raw["buffer_flush_lsn_avg_rate"],
		pctDirty: raw["buffer_flush_pct_for_dirty"], pctLSN: raw["buffer_flush_pct_for_lsn"],
		flushed: raw["buffer_flush_adaptive_total_pages"], sync: raw["buffer_flush_sync"],
	}
	now.syncPages, now.asyncAge, now.margin = raw["buffer_flush_sync_total_pages"], raw["log_max_modified_age_async"], raw["log_concurrency_margin"]
	now.at = time.Now()
	return now
}

// logStatus は、performance_schema.log_status の LSN を返す
func logStatus(s *mysql.Session, key string) int {
	return s.Int(fmt.Sprintf("select storage_engines->>'$.InnoDB.%s' from performance_schema.log_status", key))
}

// collect は、時間が過ぎるまで、1 周ごとの直前と直後の状態を集める
func collect(s *mysql.Session, spent time.Duration) []round {
	var rounds []round
	last, until := takeSample(s), time.Now().Add(spent)
	for time.Now().Before(until) {
		now := takeSample(s)
		if now.roundMetrics != last.roundMetrics {
			// 計測値は 1 つずつ書き換わり、状態は計測値より前に読んだものなので、変わり始めに気づいたら、変わり終わった後の値を読み直す
			now = takeSample(s)
			rounds = append(rounds, round{last, now})
		}
		last = now
	}
	return rounds
}

// lastRound は、集めた周の最後のものを返す
func lastRound(rounds []round) round {
	if len(rounds) == 0 {
		mysql.Fail("the page cleaner made no round")
	}
	return rounds[len(rounds)-1]
}

// limits は、redo ログの仕様の計算から決まる C と M を返す。M の換算はブロックの見出しと末尾の 16 バイトを足す
func limits(at sample) (c, margin int) {
	return int(math.Round(float64(at.asyncAge*8) / 7)), at.margin * 512 / 496
}

// age は、redo ログの年齢を返す
func age(at sample) int {
	if len(at.oldest) == 0 {
		return 0
	}
	return at.lsn - at.oldest[0]
}

// raiseAge は、同期フラッシュが始まる年齢 (約 76 MB) を超えない範囲で、ダーティーページと redo ログの年齢を増やす
func raiseAge(s *mysql.Session) {
	for first := 1; first < 24000; first += 500 {
		s.Query(fmt.Sprintf("update cmp.big set v=repeat(if(left(v, 1)='y', 'z', 'y'), %d) where id >= %d and id < %d", rowBytes, first, first+500))
		if age(takeSample(s)) >= 55_000_000 {
			return
		}
	}
	mysql.Fail("the age of the redo log stays at %d", age(takeSample(s)))
}

// pctLSN は、at の状態と I/O 容量の上限から決まる、redo ログの年齢による割合を返す
func pctLSN(at sample, ioMax int) int {
	c, margin := limits(at)
	if age(at) < (c-margin)*10/100 {
		return 0
	}
	f := float64(age(at)*100) / (float64(c*7)/8 - float64(margin))
	return int(float64(ioMax/ioCapacity) * f * math.Sqrt(f) / 7.5)
}
