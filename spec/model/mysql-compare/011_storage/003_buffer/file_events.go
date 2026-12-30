package buffer

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
)

const (
	listFile = "#ib_16384_0.dblwr"
	lruFile  = "#ib_16384_1.dblwr"
	bigFile  = "big.ibd"
)

// event は、1 回のファイルの読み書き。時刻の単位はピコ秒
type event struct {
	thread, op, file  string
	bytes, start, end int
}

func (e event) writes(file string) bool { return e.op == "write" && e.file == file }

func (e event) syncs(file string) bool { return e.op == "sync" && e.file == file }

// watchFiles は、ファイルの読み書きの記録を始める
func watchFiles(s *mysql.Session) {
	s.Query("update performance_schema.setup_instruments set enabled='YES', timed='YES' where name like 'wait/io/file/innodb/%'; " +
		"update performance_schema.setup_consumers set enabled='YES' where name like 'events_waits%'")
}

func clearEvents(s *mysql.Session) {
	s.Query("truncate table performance_schema.events_waits_history_long")
}

// fileEvents は、clearEvents の後のファイルの読み書きを、始まった順に返す
func fileEvents(s *mysql.Session) []event {
	rows := s.Query("select substring_index(t.name,'/',-1), w.operation, substring_index(w.object_name,'/',-1), " +
		"ifnull(w.number_of_bytes,0), w.timer_start, w.timer_end from performance_schema.events_waits_history_long w " +
		"join performance_schema.threads t using (thread_id) where w.event_name like 'wait/io/file/innodb/%' order by w.timer_start")
	events := make([]event, len(rows))
	for i, r := range rows {
		events[i] = event{thread: r[0], op: r[1], file: r[2], bytes: mysql.Atoi(r[3]), start: mysql.Atoi(r[4]), end: mysql.Atoi(r[5])}
	}
	return events
}

// firstEvent は、ok が成り立つ最初の読み書きを返す。無ければ nil を返す
func firstEvent(events []event, ok func(event) bool) *event {
	i := slices.IndexFunc(events, ok)
	if i < 0 {
		return nil
	}
	return &events[i]
}

// copiesFirst は、テーブルと undo のファイルに書いたどのページについても、先に書き終えた写しの数が足りているかと、書いたページの数を返す
func copiesFirst(events []event) (bool, int) {
	copies := filter(events, func(e event) bool { return e.writes(listFile) })
	pages := filter(events, func(e event) bool {
		return e.op == "write" && (strings.HasSuffix(e.file, ".ibd") || strings.HasPrefix(e.file, "undo_"))
	})
	for i, e := range pages {
		written := 0
		for _, c := range copies {
			if c.end <= e.start {
				written += c.bytes / pageSize
			}
		}
		if written <= i {
			return false, len(pages)
		}
	}
	return true, len(pages)
}

// shownTime は、base からの時間を返す
func shownTime(e *event, base int) string {
	if e == nil {
		return "なし"
	}
	return fmt.Sprintf("%.2f〜%.2f ミリ秒", float64(e.start-base)/1e9, float64(e.end-base)/1e9)
}

// slot は、二重書き込みファイルの 1 つの枠
type slot struct {
	no, space, page int
	raw             []byte
}

// dblwrSlots は、二重書き込みファイルの枠を番号の順に返す
func dblwrSlots(m *mysql.Server, name string) []slot {
	return parseSlots(m.Output(fmt.Sprintf("cat '%s/%s'", mysql.DataDir, name)))
}

func parseSlots(raw []byte) []slot {
	slots := make([]slot, 0, len(raw)/pageSize)
	for page := range slices.Chunk(raw, pageSize) {
		slots = append(slots, slot{no: len(slots), space: u32(page, 34), page: u32(page, 4), raw: page})
	}
	return slots
}

// openFile は、mysqld が開いているファイル
type openFile struct {
	path   string
	direct bool
}

var (
	openPath  = regexp.MustCompile(`(\d+) -> (\S+)`)
	openFlags = regexp.MustCompile(`fdinfo/(\d+):flags:\s+(\d+)`)
)

// openFiles は、mysqld が開いているファイルと、O_DIRECT が付いているかを返す
func openFiles(m *mysql.Server) []openFile {
	// O_DIRECT の値は CPU の種類で違う
	direct := int64(0o40000)
	if strings.TrimSpace(m.Shell("uname -m")) == "aarch64" {
		direct = 0o200000
	}
	return parseOpenFiles(m.Shell("ls -l /proc/1/fd"), m.Shell("grep flags /proc/1/fdinfo/*"), direct)
}

func parseOpenFiles(links, flags string, direct int64) []openFile {
	flagsOf := map[string]int64{}
	for _, found := range openFlags.FindAllStringSubmatch(flags, -1) {
		value, err := strconv.ParseInt(found[2], 8, 64)
		if err != nil {
			mysql.Fail("read the flags of a file: %w", err)
		}
		flagsOf[found[1]] = value
	}
	var files []openFile
	for _, found := range openPath.FindAllStringSubmatch(links, -1) {
		if value, ok := flagsOf[found[1]]; ok {
			files = append(files, openFile{path: found[2], direct: value&direct != 0})
		}
	}
	return files
}
