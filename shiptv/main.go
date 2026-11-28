package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"shiptv/sim"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "selftest":
		cmdSelftest(os.Args[2:])
	case "serve":
		cmdServe(os.Args[2:])
	case "report":
		cmdReport(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `shiptv — 船上 IGMP snooping 组播交换网络模拟器

用法:
  shiptv selftest [flags]   固定种子自测：随机开机/换台/关机/拔线/重启/询问者故障，逐 tick 校验不变量
  shiptv serve   [flags]   跑仿真并启动网页看板（默认 :8080）
  shiptv report  [flags]   只跑仿真，把状态快照与自测报告写成 JSON 文件

通用 flags:
  -seed int        随机种子（默认 42，同种子完全可复现）
  -ticks int       仿真 tick 数，1 tick=100ms（默认 3000，即 5 分钟）
  -access int      接入交换机台数（默认 16）
  -stb int         每台接入交换机下的机顶盒数（默认 200）
  -perport int     同一 access 端口共享的机顶盒数（默认 4）
  -channels int    频道数（默认 32）
  -ssm float       SSM（按源过滤）机顶盒比例（默认 0.2）
  -maxentry int    每端口组播表项上限，超限退回泛洪（默认 8）
`)
}

func commonFlags(fs *flag.FlagSet) (*int64, *int, *int, *int, *int, *int, *float64, *int) {
	seed := fs.Int64("seed", 42, "随机种子")
	ticks := fs.Int("ticks", 3000, "仿真 tick 数")
	access := fs.Int("access", 16, "接入交换机台数")
	stb := fs.Int("stb", 200, "每台接入交换机机顶盒数")
	perPort := fs.Int("perport", 4, "每 access 端口共享机顶盒数")
	channels := fs.Int("channels", 32, "频道数")
	ssm := fs.Float64("ssm", 0.2, "SSM 机顶盒比例")
	maxEntry := fs.Int("maxentry", 8, "每端口组播表项上限")
	return seed, ticks, access, stb, perPort, channels, ssm, maxEntry
}

func buildEngine(seed int64, ticks, access, stb, perPort, channels, maxEntry int, ssm float64) *sim.Engine {
	cfg := sim.TopologyConfig{
		AccessSwitches:    access,
		HostsPerAccess:    stb,
		HostsPerPort:      perPort,
		ChannelCount:      channels,
		SSMShare:          ssm,
		MaxEntriesPerPort: maxEntry,
	}
	topo := sim.BuildTopology(cfg)
	e := sim.NewEngine(topo, uint64(seed), ticks)
	e.Init()
	return e
}

func cmdSelftest(args []string) {
	fs := flag.NewFlagSet("selftest", flag.ExitOnError)
	seed, ticks, access, stb, perPort, channels, ssm, maxEntry := commonFlags(fs)
	jsonOut := fs.Bool("json", false, "以 JSON 输出报告")
	_ = fs.Parse(args)

	e := buildEngine(*seed, *ticks, *access, *stb, *perPort, *channels, *maxEntry, *ssm)
	rep := e.Run()

	if *jsonOut {
		b, _ := json.MarshalIndent(rep, "", "  ")
		fmt.Println(string(b))
	} else {
		printReport(rep)
	}
	if rep.Violations != 0 {
		fmt.Fprintf(os.Stderr, "\n自测失败：%d 次稳态不变量违例（已排除协议收敛/老化窗口内偏差）\n", rep.Violations)
		os.Exit(1)
	}
	fmt.Println("\n自测通过：每个 tick 每个端口的实收频道集合与按真实订阅计算的应收集合一致。")
}

func cmdReport(args []string) {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	seed, ticks, access, stb, perPort, channels, ssm, maxEntry := commonFlags(fs)
	out := fs.String("out", "shiptv-snapshot.json", "输出 JSON 路径")
	_ = fs.Parse(args)

	e := buildEngine(*seed, *ticks, *access, *stb, *perPort, *channels, *maxEntry, *ssm)
	rep := e.Run()
	snap := sim.BuildSnapshot(e, rep)
	b, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := os.WriteFile(*out, b, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	printReport(rep)
	fmt.Printf("\n快照已写入 %s\n", *out)
}

func printReport(r *sim.Report) {
	fmt.Println("================ 船上组播网络自测报告 ================")
	fmt.Printf("种子 %d  仿真 %d tick (%.1fs)  交换机 %d 台  主机 %d 台  频道 %d 个\n",
		r.Seed, r.Ticks, float64(r.Ticks)*sim.TickMS/1000.0, r.Switches, r.Hosts, r.Channels)
	fmt.Println("------------------------------------------------------")
	fmt.Printf("稳态不变量违例（窗口外）: %d\n", r.Violations)
	fmt.Printf("换台延迟样本 %d 条  P50=%d tick(%.0fms)  P95=%d  P99=%d  Max=%d\n",
		r.LatencySamples, r.LatencyP50, float64(r.LatencyP50)*sim.TickMS,
		r.LatencyP95, r.LatencyP99, r.LatencyMax)
	fmt.Printf("全网组播复制总量: snooping=%d  全泛洪=%d  节省 %.2f%%\n",
		r.TotalActual, r.TotalFlood, r.SavedPercent)
	fmt.Printf("交换机重启 %d 次  询问者切换 %d 次\n", r.Restarts, r.QuerierFailovers)
	fmt.Println("告警分类:")
	for code, n := range r.AlertsByCode {
		fmt.Printf("  %-24s %d\n", code, n)
	}
	if len(r.ViolationSamples) > 0 {
		fmt.Println("违例样例:")
		for _, v := range r.ViolationSamples {
			fmt.Printf("  tick=%d host=%d missing=%v extra=%v reason=%s\n",
				v.Tick, v.Host, v.Missing, v.Extra, v.Reason)
		}
	}
}
