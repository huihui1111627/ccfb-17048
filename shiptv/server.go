package main

import (
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"os"

	"shiptv/sim"
)

//go:embed web
var webFS embed.FS

func cmdServe(args []string) {
	fs2 := flag.NewFlagSet("serve", flag.ExitOnError)
	seed, ticks, access, stb, perPort, channels, ssm, maxEntry := commonFlags(fs2)
	addr := fs2.String("addr", ":8080", "监听地址")
	_ = fs2.Parse(args)

	e := buildEngine(*seed, *ticks, *access, *stb, *perPort, *channels, *maxEntry, *ssm)
	rep := e.Run()
	snap := sim.BuildSnapshot(e, rep)

	mux := http.NewServeMux()
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		enc := json.NewEncoder(w)
		_ = enc.Encode(snap)
	})
	mux.HandleFunc("/api/report", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(rep)
	})

	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))

	fmt.Printf("船上组播网络仿真看板: http://localhost%s  (seed=%d, %d 台机顶盒, %d tick)\n",
		*addr, *seed, len(e.Topo.STBs), *ticks)
	fmt.Println("接口: /api/state 完整快照  /api/report 自测报告")
	if err := http.ListenAndServe(*addr, mux); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
