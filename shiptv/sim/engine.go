package sim

import (
	"sort"
)

// LatencySample 是一次换台延迟样本：从加入/换台报文发出到首包到达。
type LatencySample struct {
	Tick     int    `json:"tick"`
	Host     HostID `json:"host"`
	Flow     FlowID `json:"flow"`
	Latency  int    `json:"latencyTicks"`
	Complete bool   `json:"complete"`
}

// EventLog 是场景事件日志（网页时间线 / 调试用）。
type EventLog struct {
	Tick    int    `json:"tick"`
	Kind    string `json:"kind"`
	Target  string `json:"target"`
	Detail  string `json:"detail"`
}

// Engine 驱动整个离散时间仿真。
type Engine struct {	Topo *Topology
	RNG  *RNG
	Tick int

	// 每个交换机的入站报文队列（上一 tick 发出、本 tick 处理）
	inbox map[SwitchID][]*Packet

	// 每个主机本 tick 实际收到的数据包对应频道集合（checker 与延迟统计共用）
	received map[HostID]map[FlowID]bool

	// 统计
	TickStats    []TickStat
	Latencies    []LatencySample
	Alerts       []Alert
	Events       []EventLog
	alertDedup   map[string]int // 同类告警冷却：key -> 上次告警 tick

	// checker
	checker *Checker
	Violations []Violation

	// 仿真参数
	DurationTicks int
	QuietTicks    int
	MaxEventsPerTick int

	pending []timedEvent
	seed    uint64

	Paused  bool
	stopReq bool

	// 主机接收计数（用于流量校验/页面）
	hostDataCount map[HostID]int64

	// 本 tick 每个端口已发出的报告频道（报告抑制），每 tick 清空
	portReports map[[2]int]map[FlowID]bool

	// 本 tick 已计入复制的 (交换机,出端口,频道)，避免多源/多包重复统计
	replSeen map[[3]int]bool
}

// NewEngine 构造仿真引擎并初始化运行状态。
func NewEngine(topo *Topology, seed uint64, durationTicks int) *Engine {
	if seed == 0 {
		seed = 0x1234abcd9e3779b9
	}
	e := &Engine{
		Topo:            topo,
		RNG:             NewRNG(seed),
		seed:            seed,
		inbox:           map[SwitchID][]*Packet{},
		received:        map[HostID]map[FlowID]bool{},
		Alerts:          []Alert{},
		Events:          []EventLog{},
		alertDedup:      map[string]int{},
		DurationTicks:   durationTicks,
		QuietTicks:      QueryInterval * 3,
		MaxEventsPerTick: 6,
		hostDataCount:   map[HostID]int64{},
		portReports:     map[[2]int]map[FlowID]bool{},
		replSeen:        map[[3]int]bool{},
	}
	e.checker = NewChecker(e)
	return e
}

// Init 安排初始场景：机顶盒随机开机并随机选台，询问者/源初始全部在线。
func (e *Engine) Init() {
	stbs := e.Topo.STBs
	// 固定种子下随机选 ~65% 机顶盒开机，开机时刻在 [1, 2*QI] 内错峰
	for _, h := range stbs {
		if e.RNG.Chance(0.65) {
			h.Powered = true
			h.CableUp = true
			bootAt := 2 + e.RNG.Intn(2*QueryInterval)
			ch := FlowID(e.RNG.Intn(e.Topo.Config.ChannelCount))
			e.scheduleSimple(bootAt, func() {
				if !h.Powered {
					return
				}
				e.joinChannel(h, ch)
			})
		} else {
			h.Powered = false
			h.CableUp = true
			h.Current = -1
		}
	}
	// 初始定时器：询问者启动查询在 tick 1 发出
	for _, q := range e.Topo.Queriers {
		q.Powered = true
		q.CableUp = true
	}
	for _, s := range e.Topo.Sources {
		s.Powered = true
		s.CableUp = true
	}
}

// scheduled 事件用闭包保存；为确定性，全部存在按 tick 排序的切片里。
type timedEvent struct {
	at   int
	fn   func()
}

func (e *Engine) scheduleSimple(at int, fn func()) {
	e.pending = append(e.pending, timedEvent{at: at, fn: fn})
}

// Step 推进一个 tick。
func (e *Engine) Step() {
	e.Tick++
	tick := e.Tick
	e.portReports = map[[2]int]map[FlowID]bool{}
	e.replSeen = map[[3]int]bool{}
	e.received = map[HostID]map[FlowID]bool{}

	// 1) 场景随机事件（进入安静期后停止制造扰动）
	if tick == e.DurationTicks-e.QuietTicks {
		e.quiesceSources()
	}
	if tick < e.DurationTicks-e.QuietTicks {
		e.scenarioEvents(tick)
	}

	// 2) 到期事件
	e.runScheduled(tick)

	// 3) 主机行为（源发包、询问者查询、机顶盒报告）
	for _, h := range e.Topo.Hosts {
		if !h.Online() {
			continue
		}
		switch h.Kind {
		case HostSource:
			e.hostSourceTick(h)
		case HostQuerier:
			e.hostQuerierTick(h)
		case HostSTB:
			e.hostSTBTick(h)
		}
	}

	// 4) 交换机定时器与队列处理
	ts := TickStat{Tick: tick}
	for _, sw := range e.Topo.Switches {
		if tick < sw.DownUntil {
			// 离线期间丢弃一切入站报文
			e.inbox[sw.ID] = e.inbox[sw.ID][:0]
			continue
		}
		if sw.DownUntil > 0 && tick == sw.DownUntil {
			// 重启恢复点：清空动态状态，checker 窗口已在重启事件处登记
			sw.resetDynamicState(e.Topo.hostCap)
			sw.DownUntil = 0
		}
		e.switchTimerTick(sw)
		// 同一 tick 内控制报文（查询/报告/离开）先于组播数据处理：
		// 保证报告先建表、数据后转发，换台延迟至少反映一个处理周期，也避免时序歧义。
		for _, p := range e.orderInbox(sw.inboxPackets(e)) {
			e.switchReceive(sw, p, &ts)
		}
		e.inbox[sw.ID] = e.inbox[sw.ID][:0]
	}

	// 5) 本 tick 主机接收集合做不变量校验（received 在 tick 开头清空，交付时累积）
	v := e.checker.Check(tick)
	ts.Violations = len(v)
	e.Violations = append(e.Violations, v...)

	// 6) 流量基线（若全网泛洪会复制多少份）与历史记录
	ts.FloodReplications = e.floodBaseline(tick)
	e.TickStats = append(e.TickStats, ts)
}

func (e *Engine) runScheduled(tick int) {
	kept := e.pending[:0]
	for _, ev := range e.pending {
		if ev.at <= tick {
			ev.fn()
		} else {
			kept = append(kept, ev)
		}
	}
	e.pending = kept
}

// orderInbox 让控制报文先于数据报文处理，同类保持入队顺序（稳定），保证可复现。
func (e *Engine) orderInbox(pkts []*Packet) []*Packet {
	// 稳定排序：data 排在最后，其余控制报文按原相对顺序在前
	out := make([]*Packet, 0, len(pkts))
	ctrl := make([]*Packet, 0, len(pkts))
	data := make([]*Packet, 0, len(pkts))
	for _, p := range pkts {
		if p.Kind == PktData {
			data = append(data, p)
		} else {
			ctrl = append(ctrl, p)
		}
	}
	out = append(out, ctrl...)
	out = append(out, data...)
	return out
}

// Run 跑到 DurationTicks 结束，返回自测报告。
func (e *Engine) Run() *Report {
	for e.Tick < e.DurationTicks {
		e.Step()
	}
	return e.BuildReport()
}

// Report 是自测汇总。
type Report struct {
	Seed              uint64          `json:"seed"`
	Ticks             int             `json:"ticks"`
	Hosts             int             `json:"hosts"`
	Switches          int             `json:"switches"`
	Channels          int             `json:"channels"`
	Violations        int             `json:"violations"`
	ViolationSamples  []Violation     `json:"violationSamples"`
	LatencyP50        int             `json:"latencyP50"`
	LatencyP95        int             `json:"latencyP95"`
	LatencyP99        int             `json:"latencyP99"`
	LatencyMax        int             `json:"latencyMax"`
	LatencySamples    int             `json:"latencySamples"`
	TotalActual       int64           `json:"totalActual"`
	TotalFlood        int64           `json:"totalFlood"`
	SavedPercent      float64         `json:"savedPercent"`
	AlertsByCode      map[string]int  `json:"alertsByCode"`
	Restarts          int             `json:"restarts"`
	QuerierFailovers  int             `json:"querierFailovers"`
}

// BuildReport 汇总延迟分位数、流量对比和告警。
func (e *Engine) BuildReport() *Report {
	r := &Report{
		Seed:         e.seed,
		Ticks:        e.Tick,
		Hosts:        len(e.Topo.Hosts),
		Switches:     len(e.Topo.Switches),
		Channels:     len(e.Topo.Flows),
		AlertsByCode: map[string]int{},
	}
	var lats []int
	for _, s := range e.Latencies {
		if s.Complete {
			lats = append(lats, s.Latency)
		}
	}
	if len(lats) > 0 {
		sort.Ints(lats)
		r.LatencyP50 = lats[len(lats)/2]
		r.LatencyP95 = lats[(len(lats)*95)/100]
		r.LatencyP99 = lats[(len(lats)*99)/100]
		r.LatencyMax = lats[len(lats)-1]
		r.LatencySamples = len(lats)
	}
	for _, ts := range e.TickStats {
		r.TotalActual += ts.ActualReplications
		r.TotalFlood += ts.FloodReplications
	}
	if r.TotalFlood > 0 {
		r.SavedPercent = float64(r.TotalFlood-r.TotalActual) / float64(r.TotalFlood) * 100
	}
	for _, a := range e.Alerts {
		r.AlertsByCode[a.Code]++
	}
	r.Violations = len(e.Violations)
	if len(e.Violations) > 20 {
		r.ViolationSamples = e.Violations[:20]
	} else {
		r.ViolationSamples = e.Violations
	}
	for _, sw := range e.Topo.Switches {
		r.Restarts += sw.RestartCount
	}
	r.QuerierFailovers = e.checker.failoverCount
	return r
}

// floodBaseline 计算"交换机不认识组播、每个频道往所有端口都发一遍"时的复制份数：
// 每台在线交换机的每个端口（入端口除外，交换机不会从来源口回发）、
// 每个当前有源在发的"不同频道"各复制一份。同频道多源不重复计。
func (e *Engine) floodBaseline(tick int) int64 {
	active := map[FlowID]bool{}
	for _, s := range e.Topo.AllSenders() {
		if !s.Online() {
			continue
		}
		for f, on := range s.Sending {
			if on {
				active[f] = true
			}
		}
	}
	if len(active) == 0 {
		return 0
	}
	var egressPorts int64
	for _, sw := range e.Topo.Switches {
		if e.Tick < sw.DownUntil {
			continue
		}
		// 泛洪时除入端口外的所有端口都会收到一份；每个频道的入端口不同，
		// 基线按"端口数 - 平均每流一个入端口"保守计算，与实际复制同口径（逐端口逐流）。
		egressPorts += int64(len(sw.Ports))
	}
	// 每个活跃流在每台交换机恰好占一个入端口，减去这些入端口。
	ingress := int64(0)
	for _, sw := range e.Topo.Switches {
		if e.Tick < sw.DownUntil {
			continue
		}
		for fl := range active {
			if _, ok := sw.SourcePort[fl]; ok {
				ingress++
			}
		}
	}
	return int64(len(active))*egressPorts - ingress
}
