package sim

// 本文件把仿真运行状态组装成网页直接消费的 JSON 快照（只读视图，不含内部位图等）。

// Snapshot 是 /api/state 的完整快照。
type Snapshot struct {
	Tick       int            `json:"tick"`
	TickMS     int            `json:"tickMS"`
	Topology   TopologyView   `json:"topology"`
	Switches   []SwitchView   `json:"switches"`
	Flows      []FlowView     `json:"flows"`
	Stats      Report         `json:"stats"`
	TickSeries []TickStat     `json:"tickSeries"`
	Alerts     []Alert        `json:"alerts"`
	Events     []EventLog     `json:"events"`
	Latencies  []LatencyView  `json:"latencies"`
}

type TopologyView struct {
	Links     []LinkView `json:"links"`
	HostCount int        `json:"hostCount"`
	STBCount  int        `json:"stbCount"`
}

type LinkView struct {
	A Endpoint `json:"a"`
	B Endpoint `json:"b"`
}

type SwitchView struct {
	ID        SwitchID       `json:"id"`
	Name      string         `json:"name"`
	Down      bool           `json:"down"`
	Restarts  int            `json:"restarts"`
	FloodOpen bool           `json:"floodOpen"`
	Ports     []PortView     `json:"ports"`
	Conflicts []ConflictInfo `json:"conflicts"`
}

type PortView struct {
	Index       PortID         `json:"index"`
	Kind        string         `json:"kind"`
	MRouter     bool           `json:"mrouter"`
	Flooded     bool           `json:"flooded"`
	HostCount   int            `json:"hostCount"`
	OnlineHosts int            `json:"onlineHosts"`
	Subscriptions []SubView    `json:"subscriptions"`
	SourceFlows  []FlowID      `json:"sourceFlows"`
	Stats       PortStats      `json:"stats"`
}

// SubView 是端口上一个频道的订阅明细。
type SubView struct {
	Flow       FlowID   `json:"flow"`
	FlowName   string   `json:"flowName"`
	Group      string   `json:"group"`
	Wildcard   []HostID `json:"wildcardHosts"`
	SSM        []SSMView `json:"ssm"`
}

type SSMView struct {
	SourceIP string   `json:"sourceIP"`
	Hosts    []HostID `json:"hosts"`
}

type FlowView struct {
	ID         FlowID `json:"id"`
	Name       string `json:"name"`
	Group      string `json:"group"`
	SourceIP   string `json:"sourceIP"`
	SourceName string `json:"sourceName"`
	// 该流在每台交换机上走到了哪些端口
	Path []FlowHopView `json:"path"`
	// 当前是否处于多源冲突
	Conflict bool `json:"conflict"`
}

type FlowHopView struct {
	Switch SwitchID `json:"switch"`
	Name   string   `json:"name"`
	In     PortID   `json:"in"`
	Outs   []PortID `json:"outs"`
}

type LatencyView struct {
	Tick    int    `json:"tick"`
	Host    HostID `json:"host"`
	Flow    FlowID `json:"flow"`
	Latency int    `json:"latencyTicks"`
	LatencyMS int  `json:"latencyMs"`
}

// BuildSnapshot 组装网页快照。
func BuildSnapshot(e *Engine, rep *Report) Snapshot {
	snap := Snapshot{
		Tick:   e.Tick,
		TickMS: TickMS,
		Stats:  *rep,
	}

	// 拓扑链路（无向边只输出一次）
	seen := map[[2]Endpoint]bool{}
	for a, b := range e.Topo.Links {
		key := [2]Endpoint{a, b}
		rev := [2]Endpoint{b, a}
		if seen[key] || seen[rev] {
			continue
		}
		seen[key] = true
		snap.Topology.Links = append(snap.Topology.Links, LinkView{A: a, B: b})
	}
	snap.Topology.HostCount = len(e.Topo.Hosts)
	snap.Topology.STBCount = len(e.Topo.STBs)

	// 频道视图
	for _, fl := range e.Topo.Flows {
		fv := FlowView{
			ID:    fl.ID,
			Name:  fl.Name,
			Group: GroupStr(fl.Group),
		}
		if src := e.Topo.PrimarySource[fl.ID]; src != nil {
			fv.SourceIP = IPStr(src.IP)
			fv.SourceName = src.Name
		}
		for _, sw := range e.Topo.Switches {
			in, ok := sw.SourcePort[fl.ID]
			if !ok {
				continue
			}
			hop := FlowHopView{Switch: sw.ID, Name: sw.Name, In: in}
			if pmap := sw.FlowPorts[fl.ID]; pmap != nil {
				for pid := range pmap {
					hop.Outs = append(hop.Outs, pid)
				}
			}
			for pid, p := range sw.Ports {
				if p.Flooded {
					hop.Outs = append(hop.Outs, PortID(pid))
				}
			}
			if _, conflict := sw.Conflicts[fl.ID]; conflict {
				fv.Conflict = true
			}
			hop.Outs = dedupPorts(hop.Outs)
			fv.Path = append(fv.Path, hop)
		}
		snap.Flows = append(snap.Flows, fv)
	}

	// 交换机/端口视图
	for _, sw := range e.Topo.Switches {
		sv := SwitchView{
			ID:        sw.ID,
			Name:      sw.Name,
			Down:      e.Tick < sw.DownUntil,
			Restarts:  sw.RestartCount,
			FloodOpen: sw.floodOpen,
		}
		for _, c := range sw.Conflicts {
			cc := *c
			sv.Conflicts = append(sv.Conflicts, cc)
		}
		for pid, p := range sw.Ports {
			pv := PortView{
				Index:   PortID(pid),
				Kind:    p.Kind.String(),
				MRouter: p.MRouterTimer > 0,
				Flooded: p.Flooded,
				Stats:   p.Stats,
			}
			pv.HostCount = len(p.Hosts)
			for hid := range p.Hosts {
				if h := e.Topo.hostByID[hid]; h != nil && h.Online() {
					pv.OnlineHosts++
				}
			}
			// 订阅明细
			if pmap := sw.FlowPorts; pmap != nil {
				for fl, pmap2 := range pmap {
					entry := pmap2[PortID(pid)]
					if entry == nil {
						continue
					}
					sub := SubView{
						Flow:     fl,
						FlowName: e.Topo.Flows[fl].Name,
						Group:    GroupStr(e.Topo.Flows[fl].Group),
					}
					for _, hid := range entry.Wildcard.Members() {
						sub.Wildcard = append(sub.Wildcard, HostID(hid))
					}
					for src, b := range entry.SSM {
						ssm := SSMView{SourceIP: IPStr(src)}
						for _, hid := range b.Members() {
							ssm.Hosts = append(ssm.Hosts, HostID(hid))
						}
						sub.SSM = append(sub.SSM, ssm)
					}
					pv.Subscriptions = append(pv.Subscriptions, sub)
				}
			}
			for fl := range p.LearnedSources {
				pv.SourceFlows = append(pv.SourceFlows, fl)
			}
			sv.Ports = append(sv.Ports, pv)
		}
		snap.Switches = append(snap.Switches, sv)
	}

	// 时间序列（抽样，避免页面过大）
	step := 1
	if len(e.TickStats) > 600 {
		step = len(e.TickStats) / 600
	}
	for i, ts := range e.TickStats {
		if i%step == 0 {
			snap.TickSeries = append(snap.TickSeries, ts)
		}
	}

	// 告警/事件只带最近 200 条
	snap.Alerts = tailAlerts(e.Alerts, 200)
	snap.Events = tailEvents(e.Events, 200)

	// 最近完成的换台延迟样本
	for i := len(e.Latencies) - 1; i >= 0 && len(snap.Latencies) < 100; i-- {
		s := e.Latencies[i]
		if !s.Complete {
			continue
		}
		snap.Latencies = append(snap.Latencies, LatencyView{
			Tick: s.Tick, Host: s.Host, Flow: s.Flow,
			Latency: s.Latency, LatencyMS: s.Latency * TickMS,
		})
	}
	return snap
}

func tailAlerts(xs []Alert, n int) []Alert {
	if len(xs) <= n {
		return xs
	}
	return xs[len(xs)-n:]
}

func tailEvents(xs []EventLog, n int) []EventLog {
	if len(xs) <= n {
		return xs
	}
	return xs[len(xs)-n:]
}
