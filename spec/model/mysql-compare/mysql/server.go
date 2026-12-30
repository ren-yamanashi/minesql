package mysql

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// Image は、比べる相手の MySQL のイメージ
	Image = "mysql:8.4.7"
	// DataDir は、コンテナの中のデータディレクトリ
	DataDir = "/var/lib/mysql"
)

// Conf は、MySQL の設定の名前と値。値が空の文字列なら名前だけを書き、"-" なら設定を書かない
type Conf map[string]string

// With は、c に other を重ねた設定を返す
func (c Conf) With(other Conf) Conf {
	merged := maps.Clone(c)
	maps.Copy(merged, other)
	return merged
}

// baseConf は、比較と関係のないページの読み書きを減らす設定と、内部の値を読むための設定
var baseConf = Conf{
	"skip-log-bin":                  "",
	"mysqlx":                        "0",
	"event_scheduler":               "OFF",
	"innodb_stats_auto_recalc":      "OFF",
	"innodb_monitor_enable":         "all",
	"cte_max_recursion_depth":       "10000000",
	"performance-schema-instrument": "wait/synch/sxlock/innodb/%=ON",
	"performance_schema_events_waits_history_long_size": "100000",
	"loose-performance_schema_max_rwlock_instances":     "100000",
	"innodb_buffer_pool_load_at_startup":                "OFF",
	// 既定の大きさだと、LRU リストを読む SELECT の一時テーブルがディスクに移り、その書き込みでバッファプールの中身が変わる
	"tmp_table_size":      "512M",
	"max_heap_table_size": "512M",
}

// Server は、比較用の MySQL のコンテナ
type Server struct {
	container string
	conf      string
}

// Create は、新しいコンテナで MySQL を起動する。設定ファイルは data の下に置く
func Create(data string) *Server {
	// 同時に 2 つを動かすときは、環境変数で名前を分ける
	container := cmp.Or(os.Getenv("MYSQL_COMPARE_CONTAINER"), "minesql-spec-compare")
	conf, err := filepath.Abs(filepath.Join(data, container))
	if err != nil {
		Fail("find the directory of the configuration: %w", err)
	}
	if err := os.MkdirAll(conf, 0o755); err != nil { //nolint:gosec // コンテナの中の mysql の利用者が読む
		Fail("make the directory of the configuration: %w", err)
	}
	m := &Server{container: container, conf: conf}
	docker("run", "-d", "--name", container, "-e", "MYSQL_ALLOW_EMPTY_PASSWORD=yes", "-v", conf+":/etc/mysql/conf.d", Image)
	// 初期化が終わる前に再起動するとデータディレクトリが不完全になる
	m.waitReady()
	return m
}

// Remove は、コンテナをボリュームと一緒に消す
func (m *Server) Remove() {
	docker("rm", "-f", "-v", m.container)
}

// Restart は、設定を書き換えて MySQL を起動し直し、接続を 1 つ返す
func (m *Server) Restart(conf Conf) *Session {
	if err := os.WriteFile(filepath.Join(m.conf, "compare.cnf"), []byte(confText(conf)), 0o644); err != nil { //nolint:gosec // コンテナの中の mysql の利用者が読む
		Fail("write the configuration: %w", err)
	}
	docker("stop", "-t", "120", m.container)
	m.Start()
	return m.Connect()
}

// Start は、止まっている MySQL を起動し、接続できるまで待つ
func (m *Server) Start() {
	docker("start", m.container)
	m.waitReady()
}

// Kill は、MySQL を終了の処理をさせずに止める
func (m *Server) Kill() {
	docker("kill", m.container)
}

// Running は、MySQL が動いているかを返す
func (m *Server) Running() bool {
	return strings.TrimSpace(string(docker("inspect", "-f", "{{.State.Running}}", m.container))) == "true"
}

// Logs は、since の後のエラーログを返す
func (m *Server) Logs(since time.Time) string {
	out, err := exec.Command("docker", "logs", "--since", strconv.FormatInt(since.Unix(), 10), m.container).CombinedOutput() //nolint:gosec // 引数は自分で組み立てたもの
	if err != nil {
		Fail("docker logs: %w: %s", err, out)
	}
	return string(out)
}

// Output は、mysqld と同じ利用者でコンテナの中のコマンドを実行し、標準出力を返す
func (m *Server) Output(script string) []byte {
	return docker("exec", "-u", "mysql", m.container, "bash", "-c", script)
}

// Shell は、Output の結果を文字列で返す
func (m *Server) Shell(script string) string {
	return string(m.Output(script))
}

func (m *Server) waitReady() {
	limit := time.Now().Add(120 * time.Second)
	for time.Now().Before(limit) {
		// 初期化の間の一時的なサーバーは TCP で待ち受けないので、TCP でつながれば初期化も終わっている
		if exec.Command("docker", "exec", m.container, "mysql", "-h127.0.0.1", "-uroot", "-N", "-e", "select 1").Run() == nil { //nolint:gosec // 引数は自分で組み立てたもの
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	Fail("MySQL does not accept connections: %s", docker("logs", "--tail", "20", m.container))
}

func confText(conf Conf) string {
	merged := baseConf.With(conf)
	lines := []string{"[mysqld]"}
	for _, name := range slices.Sorted(maps.Keys(merged)) {
		switch value := merged[name]; value {
		case "-":
		case "":
			lines = append(lines, name)
		default:
			lines = append(lines, name+"="+value)
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

func docker(args ...string) []byte {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // 引数は自分で組み立てたもの
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		Fail("docker %s: %w: %s", strings.Join(args, " "), err, stderr.String())
	}
	return out
}
