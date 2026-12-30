package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const cols = "instance_id BIGINT NOT NULL, seq INT NOT NULL, log_date DATE NOT NULL, ts_ms BIGINT NOT NULL, level VARCHAR(5) NOT NULL, msg VARCHAR(1000) NOT NULL"

var schemas = map[string]string{
	"pk":       cols + ", PRIMARY KEY (instance_id, seq, log_date)",
	"autoinc":  "id BIGINT NOT NULL AUTO_INCREMENT, " + cols + ", PRIMARY KEY (id)",
	"autoidx":  "id BIGINT NOT NULL AUTO_INCREMENT, " + cols + ", PRIMARY KEY (id), UNIQUE KEY instance_seq (instance_id, seq)",
	"levelidx": cols + ", PRIMARY KEY (instance_id, seq, log_date), KEY instance_level (instance_id, level, seq)",
	"fulltext": cols + ", PRIMARY KEY (instance_id, seq, log_date), FULLTEXT KEY msg_ft (msg)",
}

var out *os.File

func emit(kind string, v any) {
	b, _ := json.Marshal(map[string]any{"kind": kind, "data": v})
	fmt.Fprintln(out, string(b))
	fmt.Println(string(b))
}
func must(e error) {
	if e != nil {
		panic(e)
	}
}
func exec(db *sql.DB, q string) { _, e := db.Exec(q); must(e) }

func open(n int) []*sql.DB {
	var r []*sql.DB
	for i := 1; i <= n; i++ {
		db, e := sql.Open("mysql", fmt.Sprintf("root@tcp(db%d:3306)/logdb?interpolateParams=true&max_execution_time=5000&readTimeout=600s", i))
		must(e)
		db.SetMaxOpenConns(200)
		db.SetMaxIdleConns(200)
		ok := 0
		for k := 0; k < 180 && ok < 3; k++ {
			if db.Ping() == nil {
				ok++
			} else {
				ok = 0
			}
			time.Sleep(time.Second)
		}
		if ok < 3 {
			panic("DB 가 준비되지 않았다")
		}
		r = append(r, db)
	}
	return r
}

func create(dbs []*sql.DB, schema, part string) {
	for _, db := range dbs {
		exec(db, "DROP TABLE IF EXISTS instance_log")
		exec(db, "CREATE TABLE instance_log ("+schemas[schema]+") ENGINE=InnoDB "+part)
	}
}

func partitions(days int) string {
	var p []string
	for d := 1; d <= days; d++ {
		p = append(p, fmt.Sprintf("PARTITION d%02d VALUES LESS THAN ('%s')", d, day(d+1)))
	}
	return "PARTITION BY RANGE COLUMNS(log_date) (" + strings.Join(p, ",") + ", PARTITION rest VALUES LESS THAN (MAXVALUE))"
}
func day(d int) string { return time.Date(2030, 1, d, 0, 0, 0, 0, time.UTC).Format("2006-01-02") }

// preload 는 종료된 인스턴스를 채운다. 10만 줄에 1줄꼴로 드문 단어를 넣는다.
func preload(dbs []*sql.DB, lines int, date string) (first, last int64) {
	n := lines / instanceLines
	first = nextInstance.Load() + 1
	last = nextInstance.Add(int64(n))
	ids := make(chan int64, n)
	for b := first; b <= last; b++ {
		ids <- b
	}
	close(ids)
	var wg sync.WaitGroup
	for k := 0; k < 6; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var buf []byte
			for b := range ids {
				for s := int64(1); s <= instanceLines; s += 1000 {
					ls := make([]line, 0, 1000)
					for q := s; q < s+1000; q++ {
						m := msgs[(q+b*7)&8191]
						if q == 7777 && b%5 == 0 {
							m = "needle7f3a " + m
						}
						ls = append(ls, line{b, q, time.Now(), level(q), m})
					}
					buf = insertSQL(buf, ls, date)
					exec(dbs[int(b)%len(dbs)], string(buf))
				}
			}
		}()
	}
	wg.Wait()
	return
}

func base(name string, batch, rate int) Cfg {
	return Cfg{Name: name, Schema: "pk", Shards: 1, Batch: batch, Workers: 8, Assign: "instance", Rate: rate, Viewers: 30, Openers: 10, WarmS: 3, DurS: 12}
}

const minRate = 60

// limit 는 버티는 부하를 3번 찾아 중앙값을 내고, 5분 확인을 confirms 회 한다.
func limit(dbs []*sql.DB, c Cfg, start, confirms int) int {
	var best []int
	for rep := 0; rep < 3; rep++ {
		try := func(r int) bool {
			x := c
			x.Rate = r
			res := Run(dbs, x)
			emit("ramp", map[string]any{"rep": rep + 1, "res": res})
			time.Sleep(3 * time.Second)
			return res.Pass
		}
		lo, hi := 0, 0
		for r := start; ; r *= 2 {
			if try(r) {
				lo = r
				continue
			}
			hi = r
			break
		}
		for lo == 0 && hi > minRate {
			if r := hi / 2; try(r) {
				lo = r
			} else {
				hi = r
			}
		}
		for k := 0; k < 3 && lo > 0; k++ {
			if m := int(math.Sqrt(float64(lo) * float64(hi))); try(m) {
				lo = m
			} else {
				hi = m
			}
		}
		best = append(best, lo)
		if lo == 0 {
			break
		}
	}
	sort.Ints(best)
	r := best[len(best)/2]
	emit("limit_ramp", map[string]any{"name": c.Name, "reps": best, "median": r})
	for r >= minRate {
		okAll := true
		for k := 0; k < confirms; k++ {
			x := c
			x.Rate, x.WarmS, x.DurS = r, 10, 300
			res := Run(dbs, x)
			emit("confirm", map[string]any{"n": k + 1, "res": res})
			time.Sleep(5 * time.Second)
			if !res.Pass {
				okAll = false
				break
			}
		}
		if okAll {
			emit("limit", map[string]any{"name": c.Name, "rate": r})
			return r
		}
		r = r * 85 / 100
	}
	emit("limit", map[string]any{"name": c.Name, "rate": 0})
	return 0
}

const pre = 2000000

func fresh(dbs []*sql.DB, schema string) { create(dbs, schema, ""); preload(dbs, pre, day(1)) }

func arg(i, def int) int {
	if len(os.Args) > i {
		n, e := strconv.Atoi(os.Args[i])
		must(e)
		return n
	}
	return def
}

func main() {
	cmd := os.Args[1]
	var e error
	name := cmd
	if len(os.Args) > 2 {
		if _, err := strconv.Atoi(os.Args[2]); err != nil {
			name += "-" + os.Args[2]
		}
	}
	out, e = os.OpenFile("/reports/"+name+".jsonl", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	must(e)
	switch cmd {
	case "smoke": // 하네스 점검. 작은 부하에서 모든 경로가 도는지만 본다.
		dbs := open(2)
		create(dbs, "pk", "")
		preload(dbs[:1], 100000, day(1))
		c := base("smoke", 100, 1000)
		emit("smoke", Run(dbs, c))
		c.Shards, c.Skew, c.Name = 2, .8, "smoke-skew"
		emit("smoke", Run(dbs, c))
	case "batch": // batch <줄 수> <시작 부하> <확인 회차>
		dbs := open(1)
		fresh(dbs, "pk")
		limit(dbs, base("batch-"+os.Args[2], arg(2, 100), 0), arg(3, 1000), arg(4, 1))
	case "assign": // assign <부하>
		dbs := open(1)
		fresh(dbs, "pk")
		for rep := 0; rep < 3; rep++ {
			for _, a := range []string{"any", "instance"} {
				c := base("assign-"+a, 100, arg(2, 4000))
				c.Assign, c.DurS = a, 60
				emit("assign", Run(dbs, c))
				time.Sleep(3 * time.Second)
			}
		}
	case "killrun": // killrun <묶음> <부하> <커밋 확정 0|1>. 바깥에서 SIGKILL 한다.
		dbs := open(1)
		create(dbs, "pk", "")
		exec(dbs[0], "SET GLOBAL innodb_flush_log_at_trx_commit="+os.Args[4])
		c := base("kill", arg(2, 1), arg(3, 500))
		c.Viewers, c.Openers, c.DurS = 0, 0, 120
		c.state, e = os.Create("/reports/kill.state")
		must(e)
		fmt.Println("started")
		Run(dbs, c)
	case "killcheck": // killcheck <이름>
		dbs := open(1)
		b, _ := os.ReadFile("/reports/kill.state")
		gen, _ := strconv.ParseInt(string(b[:20]), 10, 64)
		ack, _ := strconv.ParseInt(string(b[21:41]), 10, 64)
		var n int64
		must(dbs[0].QueryRow("SELECT COUNT(*) FROM instance_log").Scan(&n))
		exec(dbs[0], "SET GLOBAL innodb_flush_log_at_trx_commit=1")
		emit("kill", map[string]any{"name": os.Args[2], "generated": gen, "acked": ack, "in_db": n, "lost_generated": gen - n, "lost_acked": max(0, ack-n)})
	case "delete": // delete <one|chunk|drop> <부하>
		dbs := open(1)
		how := os.Args[2]
		part := ""
		if how == "drop" {
			part = partitions(5)
		}
		create(dbs, "pk", part)
		var rng [3][2]int64
		for d := 0; d < 3; d++ {
			rng[d][0], rng[d][1] = preload(dbs, 1000000, day(d+1))
		}
		size := func() (n float64) {
			dbs[0].QueryRow("SELECT SUM(file_size)/1048576 FROM information_schema.innodb_tablespaces WHERE name LIKE 'logdb/instance_log%'").Scan(&n)
			return math.Round(n)
		}
		for d := 0; d < 3; d++ {
			c := base("delete-"+how, 100, arg(3, 4000))
			c.WarmS = 10
			var took float64
			before := size()
			c.hook = func(ctx context.Context, w *World) {
				t := time.Now()
				switch how {
				case "one":
					exec(dbs[0], fmt.Sprintf("DELETE FROM instance_log WHERE instance_id BETWEEN %d AND %d", rng[d][0], rng[d][1]))
				case "chunk":
					for {
						r, e := dbs[0].Exec(fmt.Sprintf("DELETE FROM instance_log WHERE instance_id BETWEEN %d AND %d LIMIT 2000", rng[d][0], rng[d][1]))
						must(e)
						if n, _ := r.RowsAffected(); n == 0 {
							break
						}
					}
				case "drop":
					exec(dbs[0], fmt.Sprintf("ALTER TABLE instance_log DROP PARTITION d%02d", d+1))
				}
				took = math.Round(time.Since(t).Seconds()*1000) / 1000
			}
			res := Run(dbs, c)
			emit("delete", map[string]any{"rep": d + 1, "took_s": took, "size_before_mb": before, "size_after_mb": size(), "res": res})
			time.Sleep(10 * time.Second)
		}
		c := base("delete-none", 100, arg(3, 4000))
		c.DurS = 30
		emit("delete_base", Run(dbs, c))
	case "partread":
		dbs := open(1)
		create(dbs, "pk", partitions(30))
		var f, l int64
		for d := 1; d <= 30; d++ {
			a, b := preload(dbs, 40000, day(d))
			if d == 1 {
				f = a
			}
			l = b
		}
		for _, q := range []struct{ n, s string }{
			{"이어 보기(20줄)", "SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=? AND seq>19980 %s ORDER BY seq LIMIT 2000"},
			{"처음부터 열기(1,000줄)", "SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=? %s ORDER BY seq LIMIT 1000"},
		} {
			for _, withDate := range []bool{true, false} {
				var h Hist
				r := rand.New(rand.NewSource(3))
				var parts sql.NullString
				for k := 0; k < 3000; k++ {
					b := f + r.Int63n(l-f+1)
					cond := ""
					if withDate {
						cond = "AND log_date='" + day(int((b-f)/2)+1) + "'"
					}
					s := fmt.Sprintf(q.s, cond)
					if k == 0 {
						parts = explainParts(dbs[0], s, b)
					}
					t := time.Now()
					n, e := drain(context.Background(), dbs[0], s, b)
					must(e)
					if n == 0 {
						panic("빈 결과")
					}
					h.Add(time.Since(t))
				}
				emit("partread", map[string]any{"query": q.n, "with_date": withDate, "partitions": len(strings.Split(parts.String, ",")), "p50_ms": h.Q(.5), "p99_ms": h.Q(.99)})
			}
		}
	case "shard": // shard <대수> <쏠림 %> <시작 부하> <확인 회차>
		n := arg(2, 2)
		dbs := open(n)
		fresh(dbs, "pk")
		c := base(fmt.Sprintf("shard-%d-skew-%d", n, arg(3, 0)), 100, 0)
		c.Shards, c.Skew = n, float64(arg(3, 0))/100
		limit(dbs, c, arg(4, 4000), arg(5, 1))
	case "schema": // schema <이름> <시작 부하>
		dbs := open(1)
		s := os.Args[2]
		create(dbs, s, "")
		f, l := preload(dbs, pre, day(1))
		reads(dbs[0], s, f, l)
		c := base("schema-"+s, 100, 0)
		c.Schema = s
		if arg(3, 4000) > 0 { // 0 이면 읽기만 잰다
			limit(dbs, c, arg(3, 4000), 1)
		}
	case "burst": // burst <묶음> <회차>. 평시 250줄 → 1분 동안 5,000줄 → 평시. 밀린 줄과 따라잡는 시간을 잰다.
		dbs := open(1)
		fresh(dbs, "pk")
		for rep := 1; rep <= arg(3, 1); rep++ {
			c := base("burst-"+os.Args[2], arg(2, 100), 250)
			c.WarmS, c.DurS = 20, 1
			c.segs = []seg{{30 * time.Second, 250}, {90 * time.Second, 5000}, {2 * time.Hour, 250}}
			var peak int64
			var caught float64
			c.hook = func(ctx context.Context, w *World) {
				t := time.Now().Add(-20 * time.Second) // 준비 20초를 더해 발생 시각표와 맞춘다
				for time.Since(t) < 35*time.Minute && w.errMsg.Load() == nil {
					time.Sleep(100 * time.Millisecond)
					b := w.emitted.Load() - w.committed.Load()
					peak = max(peak, b)
					if s := time.Since(t); s > 90*time.Second && b <= 250 {
						caught = math.Round((s-90*time.Second).Seconds()*10) / 10
						break
					}
				}
				time.Sleep(3 * time.Second)
			}
			res := Run(dbs, c)
			emit("burst", map[string]any{"rep": rep, "batch": c.Batch, "peak_backlog": peak, "catch_up_s": caught, "res": res})
			time.Sleep(5 * time.Second)
		}
	case "viewers": // viewers <쥐는 시간 ms> <시작 인원>. 저장 1,000줄/초를 유지하고, 조회 커넥션 10개로 몇 명까지 보여 주는지 찾는다.
		dbs := open(1)
		fresh(dbs, "pk")
		rd, e := sql.Open("mysql", "root@tcp(db1:3306)/logdb?interpolateParams=true&max_execution_time=5000")
		must(e)
		rd.SetMaxOpenConns(10)
		rd.SetMaxIdleConns(10)
		var best []int
		for rep := 1; rep <= 3; rep++ {
			try := func(n int) bool {
				c := base(fmt.Sprintf("viewers-hold-%d", arg(2, 0)), 100, 1000)
				c.Viewers, c.Openers, c.WarmS, c.readers, c.hold = n, 0, 8, []*sql.DB{rd}, time.Duration(arg(2, 0))*time.Millisecond
				res := Run(dbs, c)
				emit("viewers", map[string]any{"rep": rep, "hold_ms": arg(2, 0), "viewers": n, "res": res})
				time.Sleep(3 * time.Second)
				return res.Pass
			}
			lo, hi := 0, arg(3, 250)
			for try(hi) {
				lo, hi = hi, hi*2
			}
			for lo == 0 && hi > 2 {
				if try(hi / 2) {
					lo = hi / 2
				} else {
					hi /= 2
				}
			}
			for k := 0; k < 3 && lo > 0 && hi-lo > 1; k++ {
				if m := (lo + hi) / 2; try(m) {
					lo = m
				} else {
					hi = m
				}
			}
			best = append(best, lo)
		}
		sort.Ints(best)
		emit("viewers_limit", map[string]any{"hold_ms": arg(2, 0), "reps": best, "median": best[1]})
	case "cache":
		dbs := open(1)
		create(dbs, "pk", "")
		f, _ := preload(dbs, 200000, day(1))
		for rep := 0; rep < 3; rep++ {
			for _, running := range []bool{false, true} {
				for _, ttl := range []time.Duration{0, time.Second} {
					cache(dbs, f, running, ttl, rep+1)
					time.Sleep(3 * time.Second)
				}
			}
		}
	}
}

func explainParts(db *sql.DB, q string, b int64) (p sql.NullString) {
	rows, e := db.Query("EXPLAIN "+q, b)
	must(e)
	defer rows.Close()
	cs, _ := rows.Columns()
	for rows.Next() {
		ptr := make([]any, len(cs))
		vals := make([]sql.NullString, len(cs))
		for i := range vals {
			ptr[i] = &vals[i]
		}
		rows.Scan(ptr...)
		for i, c := range cs {
			if c == "partitions" {
				p = vals[i]
			}
		}
	}
	return
}

// reads 는 초당 1,000줄을 저장하는 동안 읽기 방식별 시간과 읽은 행 수를 잰다.
func reads(db *sql.DB, schema string, f, l int64) {
	word := "SELECT instance_id, seq, msg FROM instance_log WHERE msg LIKE '%needle7f3a%' LIMIT 1000"
	if schema == "fulltext" {
		word = "SELECT instance_id, seq, msg FROM instance_log WHERE MATCH(msg) AGAINST('needle7f3a' IN BOOLEAN MODE) LIMIT 1000"
	}
	qs := []struct {
		name, q string
		n       int
	}{
		{"이어 보기(100줄)", "SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=%d AND seq>19900 ORDER BY seq LIMIT 2000", 100},
		{"처음부터 열기(1,000줄)", "SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=%d ORDER BY seq LIMIT 1000", 100},
		{"인스턴스 하나에서 ERROR 찾기", "SELECT seq, msg FROM instance_log WHERE instance_id=%d AND level='ERROR' ORDER BY seq LIMIT 1000", 100},
		{"인스턴스 하나에서 단어 찾기", "SELECT seq, msg FROM instance_log WHERE instance_id=%d AND msg LIKE '%%needle7f3a%%' ORDER BY seq", 100},
		{"모든 인스턴스에서 단어 찾기", word, 5},
	}
	c := base("reads-"+schema, 100, 1000)
	c.Schema, c.Viewers, c.Openers, c.DurS = schema, 0, 0, 1
	c.hook = func(ctx context.Context, w *World) {
		conn, e := db.Conn(ctx)
		must(e)
		defer conn.Close()
		conn.ExecContext(ctx, "SET SESSION max_execution_time=120000")
		r := rand.New(rand.NewSource(5))
		for _, q := range qs {
			var h Hist
			var rowsRead, got int64
			n := q.n
			for k := 0; k < n; k++ {
				s := q.q
				if strings.Contains(s, "%d") {
					s = fmt.Sprintf(s, f+r.Int63n(l-f+1))
				}
				conn.ExecContext(ctx, "FLUSH STATUS")
				t := time.Now()
				g, e := drain(ctx, conn, s)
				must(e)
				h.Add(time.Since(t))
				got += int64(g)
				var v int64
				conn.QueryRowContext(ctx, "SELECT SUM(variable_value) FROM performance_schema.session_status WHERE variable_name LIKE 'Handler_read%'").Scan(&v)
				rowsRead += v
				if k >= 4 && h.Q(.5) > 1000 {
					n = k + 1
					break
				}
			}
			emit("read", map[string]any{"schema": schema, "query": q.name, "n": n, "p50_ms": h.Q(.5), "p99_ms": h.Q(.99), "rows_read_avg": rowsRead / int64(n), "rows_returned_avg": got / int64(n)})
		}
	}
	emit("read_write", Run([]*sql.DB{db}, c))
	var mb float64
	db.QueryRow("SELECT SUM(file_size)/1048576 FROM information_schema.innodb_tablespaces WHERE name LIKE 'logdb/%'").Scan(&mb)
	emit("size", map[string]any{"schema": schema, "mb": math.Round(mb)})
}

// 서버 두 대가 각자 메모리 캐시를 갖고, 200명이 나뉘어 같은 인스턴스의 마지막 500줄을 1초마다 새로 고친다.
type server struct {
	db  *sql.DB
	mu  sync.Mutex
	at  time.Time
	val int64
	ttl time.Duration
	q   *atomic.Int64
}

func (s *server) get(b int64) (int64, error) {
	s.mu.Lock()
	if s.ttl > 0 && time.Since(s.at) < s.ttl {
		v := s.val
		s.mu.Unlock()
		return v, nil
	}
	s.mu.Unlock()
	s.q.Add(1)
	rows, err := s.db.Query("SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=? ORDER BY seq DESC LIMIT 500", b)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var top int64
	for rows.Next() {
		var q, t int64
		var m sql.RawBytes
		rows.Scan(&q, &t, &m)
		top = max(top, q)
	}
	s.mu.Lock()
	s.val, s.at = top, time.Now()
	s.mu.Unlock()
	return top, rows.Err()
}

func cache(dbs []*sql.DB, finished int64, running bool, ttl time.Duration, rep int) {
	c := base("cache", 100, 2000)
	c.Viewers, c.Openers, c.WarmS = 0, 0, 2
	var perSec []int64
	var h, first Hist
	var back, total, errs atomic.Int64
	c.hook = func(ctx context.Context, w *World) {
		var q atomic.Int64
		var sv [2]*server
		for i := range sv {
			db, e := sql.Open("mysql", "root@tcp(db1:3306)/logdb?interpolateParams=true")
			must(e)
			defer db.Close()
			db.SetMaxOpenConns(10)
			db.SetMaxIdleConns(10)
			sv[i] = &server{db: db, ttl: ttl, q: &q}
		}
		b := finished
		if running {
			b = w.active[0]
		}
		end := time.Now().Add(20 * time.Second)
		t00 := time.Now()
		var wg sync.WaitGroup
		for v := 0; v < 200; v++ {
			wg.Add(1)
			go func(v int) {
				defer wg.Done()
				r := rand.New(rand.NewSource(int64(v)))
				time.Sleep(time.Duration(r.Intn(1000)) * time.Millisecond)
				var last int64
				for time.Now().Before(end) {
					t := time.Now()
					got, e := sv[r.Intn(2)].get(b) // 새로 고칠 때마다 두 서버 중 하나로 간다
					if e != nil {
						errs.Add(1)
					}
					d := time.Since(t)
					h.Add(d)
					if t.Sub(t00) < time.Second {
						first.Add(d)
					}
					total.Add(1)
					if got < last {
						back.Add(1)
					}
					last = got
					if x := time.Second - time.Since(t); x > 0 {
						time.Sleep(x)
					}
				}
			}(v)
		}
		prev := int64(0)
		for time.Now().Before(end) {
			time.Sleep(time.Second)
			n := q.Load()
			perSec = append(perSec, n-prev)
			prev = n
		}
		wg.Wait()
	}
	res := Run(dbs, c)
	var sum int64
	for _, x := range perSec {
		sum += x
	}
	emit("cache", map[string]any{"rep": rep, "running_instance": running, "ttl_ms": ttl.Milliseconds(), "views": total.Load(), "db_queries": sum, "db_queries_per_sec": perSec, "view_p50_ms": h.Q(.5), "view_p99_ms": h.Q(.99), "first_second_p99_ms": first.Q(.99), "went_back": back.Load(), "errors": errs.Load(), "db_cpu": res.DBCPU, "write_p99_ms": res.WriteP99})
}
