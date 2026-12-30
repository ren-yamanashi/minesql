package mysql

import (
	"bufio"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// end は、1 回の Send の結果の終わりを示す行
const end = "@@end@@"

// Session は、MySQL への 1 つの接続
type Session struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
}

// Connect は、新しい接続を返す
func (m *Server) Connect() *Session {
	cmd := exec.Command("docker", "exec", "-i", m.container, "mysql", "-uroot", "-N", "-B", "--unbuffered", "--force") //nolint:gosec // 引数は自分で組み立てたもの
	stdin, err := cmd.StdinPipe()
	if err != nil {
		Fail("connect: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		Fail("connect: %w", err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		Fail("connect: %w", err)
	}
	return &Session{cmd: cmd, stdin: stdin, stdout: bufio.NewReader(stdout)}
}

// Send は、結果を待たずに sql を送る。結果は Receive で読む
func (s *Session) Send(sql string) {
	if _, err := fmt.Fprintf(s.stdin, "%s;\nselect '%s';\n", sql, end); err != nil {
		Fail("send to the mysql client: %w", err)
	}
}

// Receive は、1 回の Send の結果の行を返す。allowError なら、MySQL のエラーも行として返す
func (s *Session) Receive(allowError bool) [][]string {
	rows, err := readRows(s.stdout)
	if err != nil {
		Fail("the mysql client exited: %q", rows[max(0, len(rows)-3):])
	}
	for _, row := range rows {
		if !allowError && strings.HasPrefix(row[0], "ERROR ") {
			Fail("%s", strings.Join(row, "\t"))
		}
	}
	return rows
}

// readRows は、end の行までの行を返す。end の前に終わると、そこまでの行と誤りを返す
func readRows(from *bufio.Reader) ([][]string, error) {
	var rows [][]string
	for {
		line, err := from.ReadString('\n')
		if line == "" && err != nil {
			return rows, err
		}
		line = strings.ToValidUTF8(strings.TrimSuffix(line, "\n"), "\uFFFD")
		if line == end {
			return rows, nil
		}
		rows = append(rows, strings.Split(line, "\t"))
	}
}

// Query は、sql を実行し、結果の行を返す
func (s *Session) Query(sql string) [][]string {
	s.Send(sql)
	return s.Receive(false)
}

// One は、sql の結果の最初の行の最初の値を返す
func (s *Session) One(sql string) string {
	rows := s.Query(sql)
	if len(rows) == 0 {
		Fail("no row: %s", sql)
	}
	return rows[0][0]
}

// Int は、One の結果を整数で返す
func (s *Session) Int(sql string) int {
	return Atoi(s.One(sql))
}

// Status は、状態変数の値を返す
func (s *Session) Status(name string) int {
	return s.Int(fmt.Sprintf("select variable_value from performance_schema.global_status where variable_name='%s'", name))
}

// Metrics は、INNODB_METRICS の値を名前から引く
func (s *Session) Metrics(names ...string) map[string]int {
	values := map[string]int{}
	for _, row := range s.Query(fmt.Sprintf("select name, count from information_schema.innodb_metrics where name in ('%s')", strings.Join(names, "','"))) {
		values[row[0]] = Atoi(row[1])
	}
	return values
}

// Close は、接続を閉じる
func (s *Session) Close() {
	if err := s.stdin.Close(); err != nil {
		Fail("close the mysql client: %w", err)
	}
	s.Wait()
}

// Wait は、接続が切れるまで待つ
func (s *Session) Wait() {
	exited := make(chan struct{})
	go func() {
		// MySQL を止めた後は、クライアントが誤りで終わる
		_ = s.cmd.Wait()
		close(exited)
	}()
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		Fail("the mysql client does not exit")
	}
}

// Atoi は、MySQL が返した整数を読む
func Atoi(text string) int {
	n, err := strconv.Atoi(strings.TrimSpace(text))
	if err != nil {
		Fail("read a number: %w", err)
	}
	return n
}

// WaitUntil は、cond が成り立つまで interval ごとに確かめる。timeout を過ぎたら、what を述べて止まる
func WaitUntil(what string, timeout, interval time.Duration, cond func() bool) {
	limit := time.Now().Add(timeout)
	for time.Now().Before(limit) {
		if cond() {
			return
		}
		time.Sleep(interval)
	}
	Fail("%s is still not reached after %s", what, timeout)
}
