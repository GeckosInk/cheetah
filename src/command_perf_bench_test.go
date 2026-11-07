package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

// Benchmark trasversale del dispatcher: una base di dati popolata una sola
// volta e, sopra, una famiglia di comandi rappresentativi misurati uno per
// uno. Serve a trovare i costi che si ripetono su *tutti* i comandi (parsing,
// risoluzione del nome, formattazione) e quelli dei percorsi caldi dei
// singoli. Il popolamento è dimensionabile con CHEETAHDB_CMD_BENCH_SCALE.
//
//	go test -run '^$' -bench BenchmarkCommandMix -benchmem ./src

type commandBenchFixture struct {
	db     *Database
	keys   []uint64
	pairs  []string
	nodes  []string
	engine *Engine
}

func commandBenchScale() int {
	if raw := strings.TrimSpace(os.Getenv("CHEETAHDB_CMD_BENCH_SCALE")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return 2000
}

func newCommandBenchFixture(b *testing.B, scale int) *commandBenchFixture {
	b.Helper()
	dir := b.TempDir()
	cfg := defaultConfig()
	cfg.DataDir = filepath.Join(dir, "data")
	cfg.DatabaseDefaults.PairIndexBytes = 2
	engine, err := NewEngine(&cfg, nil)
	if err != nil {
		b.Fatalf("engine: %v", err)
	}
	db, err := engine.GetDatabase(cfg.DefaultDatabase)
	if err != nil {
		b.Fatalf("database: %v", err)
	}
	fx := &commandBenchFixture{db: db, engine: engine}
	exec := func(line string) string {
		resp, err := db.ExecuteCommand(line)
		if err != nil || !strings.HasPrefix(resp, "SUCCESS") {
			b.Fatalf("%s -> %q (%v)", line, resp, err)
		}
		return resp
	}
	for i := 0; i < scale; i++ {
		resp := exec(fmt.Sprintf("INSERT payload-%06d-abcdefghijklmnop", i))
		key, _ := strconv.ParseUint(strings.TrimPrefix(resp, "SUCCESS,key="), 10, 64)
		fx.keys = append(fx.keys, key)
		name := fmt.Sprintf("ctx:w%03d:t%06d", i%97, i)
		exec(fmt.Sprintf("PAIR_SET %s %d", name, key))
		fx.pairs = append(fx.pairs, name)
	}
	nodes := scale / 4
	if nodes < 16 {
		nodes = 16
	}
	for i := 0; i < nodes; i++ {
		fx.nodes = append(fx.nodes, fmt.Sprintf("n%05d", i))
	}
	for i := 0; i < nodes; i++ {
		for j := 1; j <= 4; j++ {
			to := fx.nodes[(i*7+j*13)%nodes]
			exec(fmt.Sprintf("GRAPH_EDGE_SET from=%s to=%s type=rel%d weight=0.%d", fx.nodes[i], to, j%3, j))
		}
	}
	exec("RECORD define table=bench fields=cnt:uint:4,prob:float:4,label:string:8")
	for i := 0; i < scale; i++ {
		exec(fmt.Sprintf("RECORD set table=bench key=k%06d cnt=%d prob=0.5 label=l%d", i, i, i%10))
	}
	for i := 0; i < 64; i++ {
		exec(fmt.Sprintf("PREDICT_SET table=bench key=p%03d value=v%d prob=0.%d", i, i%4, 1+i%8))
	}
	b.Cleanup(func() { engine.Close() })
	return fx
}

func BenchmarkCommandMix(b *testing.B) {
	scale := commandBenchScale()
	fx := newCommandBenchFixture(b, scale)
	db := fx.db
	type caseDef struct {
		name string
		line func(i int) string
	}
	cases := []caseDef{
		{"READ", func(i int) string { return "READ " + strconv.FormatUint(fx.keys[i%len(fx.keys)], 10) }},
		{"INSERT", func(i int) string { return "INSERT bench-payload-" + strconv.Itoa(i) }},
		{"EDIT", func(i int) string {
			return "EDIT " + strconv.FormatUint(fx.keys[i%len(fx.keys)], 10) + " payload-edited-abcdefghijklmn"
		}},
		{"PAIR_GET", func(i int) string { return "PAIR_GET " + fx.pairs[i%len(fx.pairs)] }},
		{"PAIR_SET", func(i int) string {
			return "PAIR_SET " + fx.pairs[i%len(fx.pairs)] + " " + strconv.FormatUint(fx.keys[i%len(fx.keys)], 10)
		}},
		{"PAIR_SET_NEW", func(i int) string {
			return "PAIR_SET fresh:" + strconv.Itoa(i*7919) + ":" + strconv.Itoa(i) + " " + strconv.FormatUint(fx.keys[i%len(fx.keys)], 10)
		}},
		{"PAIR_SCAN", func(i int) string { return fmt.Sprintf("PAIR_SCAN ctx:w%03d: 32", i%97) }},
		{"PAIR_SUMMARY", func(i int) string { return fmt.Sprintf("PAIR_SUMMARY ctx:w%03d:", i%97) }},
		{"GRAPH_NODE_GET", func(i int) string { return "GRAPH_NODE_GET id=" + fx.nodes[i%len(fx.nodes)] }},
		{"GRAPH_NEIGHBORS", func(i int) string { return "GRAPH_NEIGHBORS id=" + fx.nodes[i%len(fx.nodes)] + " limit=16" }},
		{"GRAPH_DEGREE", func(i int) string { return "GRAPH_DEGREE id=" + fx.nodes[i%len(fx.nodes)] }},
		{"GRAPH_EDGE_SET", func(i int) string {
			return "GRAPH_EDGE_SET from=" + fx.nodes[i%len(fx.nodes)] + " to=" + fx.nodes[(i+1)%len(fx.nodes)] + " type=rel1 weight=0.7"
		}},
		{"GRAPH_QUERY", func(i int) string {
			return "GRAPH_QUERY MATCH (id='" + fx.nodes[i%len(fx.nodes)] + "')-[:rel1]->(*) RETURN edges LIMIT 8"
		}},
		{"GRAPH_RECALL", func(i int) string {
			return "GRAPH_RECALL seeds=" + fx.nodes[i%len(fx.nodes)] + "," + fx.nodes[(i*3+5)%len(fx.nodes)] + " hops=2 limit=16 cache=off"
		}},
		{"RECORD_GET", func(i int) string { return fmt.Sprintf("RECORD get table=bench key=k%06d", i%scale) }},
		{"RECORD_SET", func(i int) string { return fmt.Sprintf("RECORD set table=bench key=k%06d cnt=%d", i%scale, i) }},
		{"PREDICT_QUERY", func(i int) string { return fmt.Sprintf("PREDICT_QUERY table=bench key=p%03d", i%64) }},
		{"PAIR_DEL_MISS", func(i int) string { return "PAIR_DEL nothing:here:" + strconv.Itoa(i) }},
		{"UNKNOWN", func(i int) string { return "NOT_A_COMMAND x" }},
	}
	for _, c := range cases {
		c := c
		b.Run(c.name, func(b *testing.B) {
			n := 1024
			if b.N > n {
				n = b.N
			}
			lines := make([]string, n)
			for i := range lines {
				lines[i] = c.line(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := db.ExecuteCommand(lines[i]); err != nil && c.name != "PAIR_DEL_MISS" {
					b.Fatalf("%s: %v", lines[i], err)
				}
			}
		})
	}
}

// BenchmarkCommandMixParallel misura le letture da più connessioni insieme:
// è lì che un lock globale sul percorso di lettura si vede, non nel singolo
// thread.
func BenchmarkCommandMixParallel(b *testing.B) {
	scale := commandBenchScale()
	fx := newCommandBenchFixture(b, scale)
	db := fx.db
	cases := []struct {
		name string
		line func(i int) string
	}{
		{"READ", func(i int) string { return "READ " + strconv.FormatUint(fx.keys[i%len(fx.keys)], 10) }},
		{"PAIR_GET", func(i int) string { return "PAIR_GET " + fx.pairs[i%len(fx.pairs)] }},
		{"GRAPH_NEIGHBORS", func(i int) string { return "GRAPH_NEIGHBORS id=" + fx.nodes[i%len(fx.nodes)] + " limit=16" }},
		{"RECORD_GET", func(i int) string { return fmt.Sprintf("RECORD get table=bench key=k%06d", i%scale) }},
	}
	for _, c := range cases {
		c := c
		lines := make([]string, 4096)
		for i := range lines {
			lines[i] = c.line(i * 31)
		}
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			var seq atomic.Int64
			b.RunParallel(func(pb *testing.PB) {
				i := int(seq.Add(1)) * 977
				for pb.Next() {
					i++
					if _, err := db.ExecuteCommand(lines[i&4095]); err != nil {
						b.Errorf("%s: %v", lines[i&4095], err)
						return
					}
				}
			})
		})
	}
}
