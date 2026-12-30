package main

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	today         = "2030-01-31"
	instanceLines = 20000
	linger        = 100 * time.Millisecond
	tick          = 5 * time.Millisecond
	tailLimit     = 2000
)

// Hist 는 2% 간격 로그 버킷 히스토그램이다. 단위는 마이크로초.
type Hist struct {
	mu sync.Mutex
	b  [1400]int64
	n  int64
}

func bucket(us float64) int {
	if us < 1 {
		return 0
	}
	i := int(math.Log(us) / math.Log(1.02))
	if i > 1399 {
		i = 1399
	}
	return i
}
func (h *Hist) Add(d time.Duration) {
	h.mu.Lock()
	h.b[bucket(float64(d.Microseconds()))]++
	h.n++
	h.mu.Unlock()
}
func (h *Hist) Q(q float64) float64 { // 밀리초
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.n == 0 {
		return -1
	}
	want, c := int64(math.Ceil(q*float64(h.n))), int64(0)
	for i, v := range h.b {
		c += v
		if c >= want {
			return math.Round(math.Pow(1.02, float64(i+1))/10) / 100
		}
	}
	return -1
}

type line struct {
	instance, seq int64
	at            time.Time
	level         string
	msg           string
}

type queue struct {
	mu   sync.Mutex
	l    []line
	head int
}

func (q *queue) push(x []line) { q.mu.Lock(); q.l = append(q.l, x...); q.mu.Unlock() }

// take 는 묶음이 찼거나 가장 오래된 줄이 linger 를 넘겼을 때만 꺼낸다.
func (q *queue) take(n int, dst []line) []line {
	q.mu.Lock()
	defer q.mu.Unlock()
	have := len(q.l) - q.head
	if have == 0 || (have < n && time.Since(q.l[q.head].at) < linger) {
		return nil
	}
	if n > have {
		n = have
	}
	dst = append(dst[:0], q.l[q.head:q.head+n]...)
	q.head += n
	if q.head > 1<<16 && q.head*2 > len(q.l) {
		q.l = append([]line(nil), q.l[q.head:]...)
		q.head = 0
	}
	return dst
}

type Cfg struct {
	Name    string  `json:"name"`
	Schema  string  `json:"schema"`
	Shards  int     `json:"shards"`
	Batch   int     `json:"batch"`
	Workers int     `json:"workers"`
	Assign  string  `json:"assign"`
	Rate    int     `json:"rate"`
	Skew    float64 `json:"skew"`
	Viewers int     `json:"viewers"`
	Openers int     `json:"openers"`
	WarmS   int     `json:"warm_s"`
	DurS    int     `json:"dur_s"`
	hook    func(context.Context, *World)
	segs    []seg         // 비어 있으면 Rate 로 일정하게 만든다
	readers []*sql.DB     // 비어 있으면 쓰기와 같은 풀에서 읽는다
	hold    time.Duration // 조회한 뒤 커넥션을 쥔 채 기다리는 시간
	state   *os.File
}

type Res struct {
	Cfg
	At         string             `json:"at"`
	Seconds    float64            `json:"seconds"`
	Committed  int64              `json:"committed_lines"`
	PerSec     float64            `json:"committed_per_sec"`
	Backlog    int64              `json:"backlog_end"`
	AvgBatch   float64            `json:"avg_batch"`
	WriteP50   float64            `json:"write_p50_ms"`
	WriteP99   float64            `json:"write_p99_ms"`
	TailP50    float64            `json:"tail_p50_ms"`
	TailP99    float64            `json:"tail_p99_ms"`
	OpenP99    float64            `json:"open_p99_ms"`
	ViewLagP99 float64            `json:"view_lag_p99_ms"`
	ViewLagMax float64            `json:"view_lag_max_ms"`
	Missing    int64              `json:"missing_lines"`
	Disorder   int64              `json:"disorder_lines"`
	TailN      int64              `json:"tail_queries"`
	DBCPU      []float64          `json:"db_cpu_cores"`
	DBThrottle []float64          `json:"db_cpu_throttled_ratio"`
	Lost       int64              `json:"committed_but_absent"`
	DBWIOPS    []float64          `json:"db_write_iops"`
	LoadCPU    float64            `json:"load_cpu_cores"`
	Status     map[string]float64 `json:"status_per_sec"`
	Err        string             `json:"err,omitempty"`
	Pass       bool               `json:"pass"`
	Why        string             `json:"why,omitempty"`
}

// seg 는 until 까지 초당 rate 줄을 만드는 구간이다.
type seg struct {
	until time.Duration
	rate  float64
}

func (c Cfg) due(t time.Duration) int64 {
	if len(c.segs) == 0 {
		return int64(t.Seconds() * float64(c.Rate))
	}
	var n float64
	var from time.Duration
	for _, s := range c.segs {
		n += (min(t, s.until) - from).Seconds() * s.rate
		if t <= s.until {
			break
		}
		from = s.until
	}
	return int64(n)
}

// World 는 실행 하나가 공유하는 상태다.
type World struct {
	cfg       Cfg
	dbs       []*sql.DB
	mu        sync.RWMutex
	active    []int64
	seen      []int64
	final     map[int64]int64
	emitted   atomic.Int64
	committed atomic.Int64
	batches   atomic.Int64
	errMsg    atomic.Value
}

func (w *World) db(instance int64) *sql.DB {
	if len(w.cfg.readers) > 0 {
		return w.cfg.readers[int(instance)%len(w.cfg.readers)]
	}
	return w.dbs[int(instance)%len(w.dbs)]
}

var msgs []string
var nextInstance atomic.Int64

func init() {
	words := strings.Fields("compile module package dependency resolved download cache layer step running task finished test passed skipped artifact upload image push digest warning deprecated option class method target source output checksum verify archive release version branch commit fetch origin remote object delta workspace container registry manifest")
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 8192; i++ {
		var b strings.Builder
		n := 120 + r.Intn(160)
		fmt.Fprintf(&b, "[step %d/%d] ", 1+r.Intn(12), 12)
		for b.Len() < n {
			b.WriteString(words[r.Intn(len(words))])
			b.WriteByte(' ')
		}
		msgs = append(msgs, b.String())
	}
}

func level(i int64) string {
	if i%100 == 0 {
		return "ERROR"
	}
	return "INFO"
}

func insertSQL(buf []byte, ls []line, date string) []byte {
	buf = append(buf[:0], "INSERT INTO instance_log(instance_id,seq,log_date,ts_ms,level,msg) VALUES "...)
	for i := range ls {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '(')
		buf = strconv.AppendInt(buf, ls[i].instance, 10)
		buf = append(buf, ',')
		buf = strconv.AppendInt(buf, ls[i].seq, 10)
		buf = append(buf, ",'"...)
		buf = append(buf, date...)
		buf = append(buf, "',"...)
		buf = strconv.AppendInt(buf, ls[i].at.UnixMilli(), 10)
		buf = append(buf, ",'"...)
		buf = append(buf, ls[i].level...)
		buf = append(buf, "','"...)
		buf = append(buf, ls[i].msg...)
		buf = append(buf, "')"...)
	}
	return buf
}

func (w *World) fail(e error) {
	if e != nil && w.errMsg.Load() == nil {
		w.errMsg.Store(e.Error())
	}
}

func cpuSelf() float64 {
	var r syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &r)
	return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
}

// cg 는 DB 컨테이너의 cgroup 에서 CPU 초와 쓰기 횟수를 읽는다.
func cg(i int) (cpu, wios, thr float64) {
	id := os.Getenv(fmt.Sprintf("DB%d_ID", i+1))
	b, _ := os.ReadFile("/hostcg/docker/" + id + "/cpu.stat")
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "usage_usec ") {
			v, _ := strconv.ParseFloat(l[11:], 64)
			cpu = v / 1e6
		}
		if strings.HasPrefix(l, "throttled_usec ") {
			v, _ := strconv.ParseFloat(l[15:], 64)
			thr = v / 1e6
		}
	}
	b, _ = os.ReadFile("/hostcg/docker/" + id + "/io.stat")
	for _, f := range strings.Fields(string(b)) {
		if strings.HasPrefix(f, "wios=") {
			v, _ := strconv.ParseFloat(f[5:], 64)
			wios += v
		}
	}
	return
}

func status(db *sql.DB) map[string]float64 {
	m := map[string]float64{}
	rows, err := db.Query("SELECT variable_name, variable_value FROM performance_schema.global_status WHERE variable_name IN ('Innodb_os_log_fsyncs','Innodb_data_fsyncs','Innodb_data_writes','Innodb_buffer_pool_reads','Innodb_rows_read','Com_insert','Innodb_log_waits','Innodb_buffer_pool_wait_free')")
	if err != nil {
		return m
	}
	defer rows.Close()
	for rows.Next() {
		var k, v string
		rows.Scan(&k, &v)
		m[k], _ = strconv.ParseFloat(v, 64)
	}
	return m
}

func Run(dbs []*sql.DB, c Cfg) Res {
	w := &World{cfg: c, dbs: dbs[:c.Shards], final: map[int64]int64{}}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var writeH, tailH, openH, lagH [2]Hist // 0: 준비, 1: 측정
	var phase atomic.Int32
	var missing, disorder atomic.Int64
	var wg sync.WaitGroup

	// 쓰기 연결. 인스턴스마다 하나면 줄마다 정해진 큐, 아무나면 DB 마다 큐 하나.
	nq := c.Shards * c.Workers
	if c.Assign == "any" {
		nq = c.Shards
	}
	qs := make([]*queue, nq)
	for i := range qs {
		qs[i] = &queue{}
	}
	route := func(b int64) int {
		s := int(b) % c.Shards
		if c.Assign == "any" {
			return s
		}
		return s*c.Workers + int(b/int64(c.Shards))%c.Workers
	}
	for i := 0; i < c.Shards*c.Workers; i++ {
		q := qs[min(i, nq-1)]
		if c.Assign == "any" {
			q = qs[i/c.Workers]
		}
		db := w.dbs[i/c.Workers]
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := db.Conn(ctx)
			if err != nil {
				w.fail(err)
				return
			}
			defer conn.Close()
			var ls []line
			var buf []byte
			for ctx.Err() == nil {
				ls2 := q.take(c.Batch, ls)
				if ls2 == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				ls = ls2
				buf = insertSQL(buf, ls, today)
				if _, err := conn.ExecContext(ctx, string(buf)); err != nil {
					if ctx.Err() == nil {
						w.fail(err)
					}
					return
				}
				now, p := time.Now(), phase.Load()
				n := w.committed.Add(int64(len(ls)))
				w.batches.Add(1)
				if c.state != nil {
					c.state.WriteAt([]byte(fmt.Sprintf("%020d", n)), 21)
				}
				for k := range ls {
					writeH[p].Add(now.Sub(ls[k].at))
				}
			}
		}()
	}

	// 로그 발생. 정한 시각표대로 만들고 저장이 느려져도 멈추지 않는다.
	const instances = 40
	firstInstance := nextInstance.Load() + 1
	seqs := make([]int64, instances)
	for i := 0; i < instances; i++ {
		id := nextInstance.Add(1)
		w.active = append(w.active, id)
		w.seen = append(w.seen, id)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		start := time.Now()
		var made, rr, ln int64
		var prev time.Duration
		tmp := make([][]line, nq)
		t := time.NewTicker(tick)
		defer t.Stop()
		for ctx.Err() == nil {
			<-t.C
			now := time.Since(start)
			due, base := c.due(now), made
			for i := range tmp {
				tmp[i] = tmp[i][:0]
			}
			if c.state != nil {
				c.state.WriteAt([]byte(fmt.Sprintf("%020d", due)), 0)
			}
			for ; made < due; made++ {
				ln++
				slot := 0
				if c.Skew == 0 || float64(ln%100) >= c.Skew*100 {
					rr++
					slot = int(rr % instances)
					if c.Skew > 0 && slot == 0 {
						slot = 1
					}
				}
				seqs[slot]++
				// 이번 틱에 만든 줄의 발생 시각을 틱 안에 고르게 나눈다
				at := start.Add(prev + time.Duration(float64(now-prev)*float64(made-base+1)/float64(due-base)))
				b := w.active[slot]
				q := route(b)
				tmp[q] = append(tmp[q], line{b, seqs[slot], at, level(ln), msgs[ln&8191]})
				if seqs[slot] == instanceLines && !(c.Skew > 0 && slot == 0) {
					id := nextInstance.Add(1)
					w.mu.Lock()
					w.final[b] = instanceLines
					w.active[slot] = id
					w.seen = append(w.seen, id)
					w.mu.Unlock()
					seqs[slot] = 0
				}
			}
			prev = now
			for i := range tmp {
				if len(tmp[i]) > 0 {
					w.emitted.Add(int64(len(tmp[i])))
					qs[i].push(tmp[i])
				}
			}
		}
	}()

	// 이어 보는 사람. 마지막으로 본 순번 다음부터 읽고, 순번이 건너뛰면 빠진 줄로 센다.
	for v := 0; v < c.Viewers; v++ {
		wg.Add(1)
		go func(v int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(v)))
			time.Sleep(time.Duration(r.Intn(1000)) * time.Millisecond)
			b, cur, caught := w.active[v%instances], int64(0), false
			for ctx.Err() == nil {
				t0 := time.Now()
				// 커넥션을 풀에서 직접 꺼낸다. 결과를 끝까지 읽으면 드라이버가 커넥션을 바로 돌려주므로, 쥐는 시간은 Close 를 미뤄야 만들어진다.
				conn, err := w.db(b).Conn(ctx)
				if err != nil {
					if ctx.Err() == nil {
						w.fail(err)
					}
					return
				}
				rows, err := conn.QueryContext(ctx, "SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=? AND seq>? AND log_date=? ORDER BY seq LIMIT ?", b, cur, today, tailLimit)
				if err != nil {
					conn.Close()
					if ctx.Err() == nil {
						w.fail(err)
					}
					return
				}
				n, oldest := 0, int64(0)
				for rows.Next() {
					var s, ts int64
					var m sql.RawBytes
					rows.Scan(&s, &ts, &m)
					if n == 0 {
						oldest = ts
					}
					if s <= cur {
						disorder.Add(1)
					} else if s > cur+1 {
						missing.Add(s - cur - 1)
					}
					cur = s
					n++
				}
				err = rows.Err()
				rows.Close()
				took := time.Since(t0) // 커넥션을 기다린 시간 + 조회 시간. 쥐고 있는 시간은 뺀다
				arrived := time.Now()
				if c.hold > 0 && ctx.Err() == nil {
					select {
					case <-ctx.Done():
					case <-time.After(c.hold):
					}
				}
				conn.Close()
				if ctx.Err() != nil {
					return
				}
				if err != nil {
					w.fail(err)
					return
				}
				p := phase.Load()
				tailH[p].Add(took)
				if n < tailLimit {
					caught = true
				}
				// 처음 따라잡은 뒤부터, 받은 줄 중 가장 오래 기다린 줄이 생긴 때부터 화면 도착까지를 잰다.
				if n > 0 && caught {
					lagH[p].Add(arrived.Sub(time.UnixMilli(oldest)))
				}
				w.mu.RLock()
				f, done := w.final[b]
				if done && cur >= f {
					b, cur, caught = w.active[r.Intn(instances)], 0, false
				}
				w.mu.RUnlock()
				if n < tailLimit {
					if d := time.Second - time.Since(t0); d > 0 {
						select {
						case <-ctx.Done():
						case <-time.After(d):
						}
					}
				}
			}
		}(v)
	}
	// 처음부터 여는 사람. 합쳐서 초당 Openers 회.
	for o := 0; o < c.Openers; o++ {
		wg.Add(1)
		go func(o int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(1000 + o)))
			for ctx.Err() == nil {
				w.mu.RLock()
				b := w.seen[r.Intn(len(w.seen))]
				w.mu.RUnlock()
				t0 := time.Now()
				if _, err := drain(ctx, w.db(b), "SELECT seq, ts_ms, msg FROM instance_log WHERE instance_id=? AND log_date=? ORDER BY seq LIMIT 1000", b, today); err != nil {
					if ctx.Err() == nil {
						w.fail(err)
					}
					return
				}
				openH[phase.Load()].Add(time.Since(t0))
				select {
				case <-ctx.Done():
				case <-time.After(time.Second - time.Since(t0)):
				}
			}
		}(o)
	}

	time.Sleep(time.Duration(c.WarmS) * time.Second)
	phase.Store(1)
	t0, com0, bat0, self0 := time.Now(), w.committed.Load(), w.batches.Load(), cpuSelf()
	cpu0, io0, th0, st0 := make([]float64, c.Shards), make([]float64, c.Shards), make([]float64, c.Shards), status(w.dbs[0])
	for i := range cpu0 {
		cpu0[i], io0[i], th0[i] = cg(i)
	}
	if c.hook != nil {
		c.hook(ctx, w)
	}
	if d := time.Duration(c.DurS)*time.Second - time.Since(t0); d > 0 {
		deadline := time.After(d)
	loop:
		for {
			select {
			case <-deadline:
				break loop
			case <-time.After(200 * time.Millisecond):
				// 5초분 넘게 밀리면 더 볼 것 없이 실패다. 메모리를 지키려고 일찍 끝낸다.
				if w.errMsg.Load() != nil || (c.hook == nil && w.emitted.Load()-w.committed.Load() > int64(c.Rate)*5) {
					break loop
				}
			}
		}
	}
	sec := time.Since(t0).Seconds()
	res := Res{Cfg: c, At: time.Now().Format(time.RFC3339), Seconds: sec, Backlog: w.emitted.Load() - w.committed.Load()}
	res.Committed = w.committed.Load() - com0
	if n := w.batches.Load() - bat0; n > 0 {
		res.AvgBatch = math.Round(float64(res.Committed)/float64(n)*10) / 10
	}
	res.PerSec = math.Round(float64(res.Committed) / sec)
	res.LoadCPU = math.Round((cpuSelf()-self0)/sec*100) / 100
	for i := range cpu0 {
		a, b, th := cg(i)
		res.DBThrottle = append(res.DBThrottle, math.Round((th-th0[i])/sec*100)/100)
		res.DBCPU = append(res.DBCPU, math.Round((a-cpu0[i])/sec*100)/100)
		res.DBWIOPS = append(res.DBWIOPS, math.Round((b-io0[i])/sec))
	}
	res.Status = map[string]float64{}
	for k, v := range status(w.dbs[0]) {
		res.Status[k] = math.Round((v - st0[k]) / sec)
	}
	stop()
	wg.Wait()
	if c.DurS >= 60 && c.Schema != "autoinc" && w.errMsg.Load() == nil {
		var n int64
		for _, db := range w.dbs {
			var k int64
			db.QueryRow("SELECT /*+ MAX_EXECUTION_TIME(120000) */ COUNT(*) FROM instance_log WHERE instance_id>=?", firstInstance).Scan(&k)
			n += k
		}
		if d := w.committed.Load() - n; d > 0 {
			res.Lost = d
		}
	}
	res.WriteP50, res.WriteP99 = writeH[1].Q(.5), writeH[1].Q(.99)
	res.TailP50, res.TailP99, res.TailN = tailH[1].Q(.5), tailH[1].Q(.99), tailH[1].n
	res.OpenP99, res.ViewLagP99 = openH[1].Q(.99), lagH[1].Q(.99)
	res.ViewLagMax = lagH[1].Q(1)
	res.Missing, res.Disorder = missing.Load(), disorder.Load()
	if e := w.errMsg.Load(); e != nil {
		res.Err = e.(string)
	}
	var why []string
	chk := func(bad bool, s string) {
		if bad {
			why = append(why, s)
		}
	}
	chk(res.Err != "", "오류")
	chk(res.WriteP99 > 1000 || res.WriteP99 < 0, "저장 p99")
	chk(res.Backlog > int64(c.Rate), "밀린 줄")
	chk(c.Viewers > 0 && (res.TailP99 > 200 || res.TailP99 < 0), "이어 보기 p99")
	chk(c.Openers > 0 && (res.OpenP99 > 200 || res.OpenP99 < 0), "처음부터 열기 p99")
	chk(c.Viewers > 0 && res.ViewLagP99 > 2500, "화면 도착 p99")
	chk(res.Missing > 0, "빠진 줄")
	chk(res.Disorder > 0, "순서")
	chk(res.Lost > 0, "커밋 뒤 없음")
	res.Why, res.Pass = strings.Join(why, ", "), len(why) == 0
	return res
}

func drain(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, s string, a ...any) (int, error) {
	rows, err := q.QueryContext(ctx, s, a...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	raw := make([]sql.RawBytes, len(cols))
	ptr := make([]any, len(cols))
	for i := range raw {
		ptr[i] = &raw[i]
	}
	n := 0
	for rows.Next() {
		if err := rows.Scan(ptr...); err != nil {
			return n, err
		}
		n++
	}
	return n, rows.Err()
}
