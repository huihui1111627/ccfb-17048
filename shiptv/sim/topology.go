package sim

// TopologyConfig 决定树形交换网络的形状与终端规模。
type TopologyConfig struct {
	AccessSwitches    int
	HostsPerAccess    int     // 每台接入交换机下的机顶盒数
	HostsPerPort      int     // 同一个 access 端口挂几台机顶盒（验证端口共享/最后离开语义）
	ChannelCount      int
	SSMShare          float64 // 多大比例的机顶盒按指定源（SSM）方式订阅
	MaxEntriesPerPort int
}

// FlowInfo 是一个电视频道（组播流）的静态描述。
type FlowInfo struct {
	ID    FlowID
	Name  string
	Group uint32
}

// Topology 是建好的全网静态结构（动态运行状态在 Engine/Switch/Host 里）。
type Topology struct {
	Config TopologyConfig

	Switches []*Switch
	Hosts    []*Host // 含 STB / 源 / 询问者，ID 即下标
	Links    map[Endpoint]Endpoint

	Sources  []*Host
	Spares   []*Host // 备用频道源（初始不发流，供换源/双源事件使用）
	Queriers []*Host
	STBs     []*Host

	Flows []FlowInfo

	// PrimarySource 记录每个频道的"正经源"，SSM 机顶盒按它的 IP 做源过滤。
	PrimarySource map[FlowID]*Host

	hostByID map[HostID]*Host
	hostCap  int
}

// AllSenders 返回所有可能发频道流的主机：主源 + 备用源（换源/双源事件中备用源会发流）。
func (t *Topology) AllSenders() []*Host {
	out := make([]*Host, 0, len(t.Sources)+len(t.Spares))
	out = append(out, t.Sources...)
	out = append(out, t.Spares...)
	return out
}

// IPStr 把 uint32 转成点分十进制。
func IPStr(ip uint32) string {
	if ip == 0 {
		return "*"
	}
	b := make([]byte, 0, 15)
	parts := []uint32{ip >> 24, ip >> 16, ip >> 8, ip}
	for i, p := range parts {
		if i > 0 {
			b = append(b, '.')
		}
		n := p & 0xff
		if n == 0 {
			b = append(b, '0')
			continue
		}
		var db [3]byte
		j := 3
		for n > 0 {
			j--
			db[j] = byte('0' + n%10)
			n /= 10
		}
		b = append(b, db[j:]...)
	}
	return string(b)
}

// GroupStr 组播组地址。
func GroupStr(g uint32) string {
	if g == 0 {
		return "*"
	}
	return IPStr(g)
}

// BuildTopology 按固定结构建一棵交换树：
//
//	core（挂两个询问者 + 若干频道源）
//	└── agg x N（按比例聚合，约每 8 台接入一个 agg）
//	     └── access x M（每台挂 HostsPerAccess 个机顶盒）
//
// 一切按确定顺序编号，不使用随机数。
func BuildTopology(cfg TopologyConfig) *Topology {
	if cfg.MaxEntriesPerPort <= 0 {
		cfg.MaxEntriesPerPort = 8
	}
	t := &Topology{
		Config:        cfg,
		Links:         make(map[Endpoint]Endpoint),
		hostByID:      make(map[HostID]*Host),
		PrimarySource: map[FlowID]*Host{},
	}

	// ---- 交换机骨架 ----
	// connect 在父子交换机之间各建一个端口并登记链路，返回 (父端口, 子端口)。
	connect := func(parent, child *Switch) (PortID, PortID) {
		pp := PortID(len(parent.Ports))
		parent.Ports = append(parent.Ports, newPort(0))
		parent.Ports[pp].Kind = PortDownlink
		cp := PortID(len(child.Ports))
		child.Ports = append(child.Ports, newPort(0))
		child.Ports[cp].Kind = PortUplink
		child.Uplink = cp
		child.ParentSW = parent.ID
		child.ParentPT = pp
		t.Links[Endpoint{parent.ID, pp}] = Endpoint{child.ID, cp}
		t.Links[Endpoint{child.ID, cp}] = Endpoint{parent.ID, pp}
		return pp, cp
	}

	aggCount := (cfg.AccessSwitches + 7) / 8
	core := t.newSwitch("sw-core", -1, -1, cfg)
	aggs := make([]*Switch, aggCount)
	for i := range aggs {
		aggs[i] = t.newSwitch(nameN("sw-agg", i), -1, -1, cfg)
		connect(core, aggs[i])
	}

	access := make([]*Switch, cfg.AccessSwitches)
	for i := range access {
		parent := aggs[i/8]
		sw := t.newSwitch(nameN("sw-acc", i), -1, -1, cfg)
		access[i] = sw
		connect(parent, sw)
	}

	// ---- 频道（组播组）----
	groupBase := uint32(239)<<24 | uint32(10)<<16
	for f := 0; f < cfg.ChannelCount; f++ {
		t.Flows = append(t.Flows, FlowInfo{
			ID:    FlowID(f),
			Name:  nameN("ch", f+1),
			Group: groupBase | uint32(f),
		})
	}

	// ---- 频道源：每个频道一个主源，集中挂在 core 的 access 口上 ----
	for _, fl := range t.Flows {
		src := t.addHost(nameN("src", int(fl.ID)+1), HostSource, core)
		src.Sending = map[FlowID]bool{fl.ID: true}
		src.IP = 10<<24 | 1<<16 | uint32(fl.ID)
		t.Sources = append(t.Sources, src)
		t.PrimarySource[fl.ID] = src
	}
	// 备用源（换源/双源事件用），挂 core，初始不发流
	for i := 0; i < 4; i++ {
		sp := t.addHost(nameN("spare", i+1), HostSource, core)
		sp.IP = 10<<24 | 2<<16 | uint32(i+1)
		sp.Sending = map[FlowID]bool{}
		sp.Powered = true
		sp.CableUp = true
		t.Spares = append(t.Spares, sp)
	}

	// ---- 两个询问者：一主一备，挂 core ----
	for i := 0; i < 2; i++ {
		q := t.addHost(nameN("querier", i+1), HostQuerier, core)
		q.IP = 192<<24 | 168<<16 | uint32(i+1)
		t.Queriers = append(t.Queriers, q)
	}

	// ---- 机顶盒：按确定顺序挂到各 access ----
	hostID := HostID(len(t.Hosts))
	for si, sw := range access {
		// 每台 access 分配 (HostsPerAccess/HostsPerPort) 个 access 口
		portsNeeded := (cfg.HostsPerAccess + cfg.HostsPerPort - 1) / cfg.HostsPerPort
		for p := 0; p < portsNeeded; p++ {
			port := PortID(len(sw.Ports))
			sw.Ports = append(sw.Ports, newPort(0))
			sw.Ports[port].Kind = PortAccess
			for h := 0; h < cfg.HostsPerPort && p*cfg.HostsPerPort+h < cfg.HostsPerAccess; h++ {
				stb := t.addHostAt(nameN("stb", int(hostID)+1), HostSTB, Endpoint{sw.ID, port})
				stb.IP = 172<<24 | 16<<16 | uint32(si)<<8 | uint32(hostID&0xff)
				stb.UseSSM = float64(hostID%100)/100.0 < cfg.SSMShare
				hostID++
				t.STBs = append(t.STBs, stb)
			}
		}
	}

	t.hostCap = len(t.Hosts) + 1
	for _, sw := range t.Switches {
		sw.HostCap = t.hostCap
	}
	// 重建端口位图容量（newPort 时还不知道规模）
	for _, sw := range t.Switches {
		for _, p := range sw.Ports {
			p.Subtree = NewBitset(t.hostCap)
		}
	}
	// 预计算每个端口下的主机集合（静态拓扑，供伪造报文校验）
	t.computeSubtrees()
	// 按各端口实际下挂主机规模标定控制报文限速令牌桶
	for _, sw := range t.Switches {
		for _, p := range sw.Ports {
			p.recomputeRateLimit()
		}
	}
	return t
}

func (t *Topology) newSwitch(name string, parentSW SwitchID, parentPT PortID, cfg TopologyConfig) *Switch {
	sw := &Switch{
		ID:                SwitchID(len(t.Switches)),
		Name:              name,
		Ports:             []*Port{},
		Uplink:            -1,
		ParentSW:          parentSW,
		ParentPT:          parentPT,
		FlowPorts:         map[FlowID]map[PortID]*memberEntry{},
		LMQ:               map[FlowID]*lmqState{},
		SourcePort:        map[FlowID]PortID{},
		SourceIP:          map[FlowID]uint32{},
		Conflicts:         map[FlowID]*ConflictInfo{},
		MaxEntriesPerPort: cfg.MaxEntriesPerPort,
	}
	t.Switches = append(t.Switches, sw)
	return sw
}

func (t *Topology) addHost(name string, kind HostKind, sw *Switch) *Host {
	port := PortID(len(sw.Ports))
	sw.Ports = append(sw.Ports, newPort(0))
	sw.Ports[port].Kind = PortAccess
	return t.addHostAt(name, kind, Endpoint{sw.ID, port})
}

func (t *Topology) addHostAt(name string, kind HostKind, ep Endpoint) *Host {
	h := &Host{
		ID:     HostID(len(t.Hosts)),
		Kind:   kind,
		Name:   name,
		Attach: ep,
		Powered: true,
		CableUp: true,
		Current: -1,
		QueryDue:      -1,
		GSQFlow:       -1,
		GSQDue:        -1,
		retryCount:    map[FlowID]int{},
		Pending:       map[FlowID]int{},
		PendingStart:  map[FlowID]int{},
	}
	t.Hosts = append(t.Hosts, h)
	t.hostByID[h.ID] = h
	sw := t.Switches[ep.Switch]
	sw.Ports[ep.Port].Hosts[h.ID] = h
	return h
}

// computeSubtrees 自底向上把 access 口的主机集合汇总到上联方向。
func (t *Topology) computeSubtrees() {
	// 先填 access 口
	for _, h := range t.Hosts {
		sw := t.Switches[h.Attach.Switch]
		sw.Ports[h.Attach.Port].Subtree.Set(int(h.ID))
	}
	// 从叶子往核心：每个 downlink 口 = 对端交换机所有端口主机之并
	// 树无环，按 ID 反向处理（core 先建、access 后建）即可保证子先于父。
	for i := len(t.Switches) - 1; i >= 0; i-- {
		sw := t.Switches[i]
		for pi, p := range sw.Ports {
			if p.Kind != PortDownlink {
				continue
			}
			remote := t.Links[Endpoint{sw.ID, PortID(pi)}]
			child := t.Switches[remote.Switch]
			for _, cp := range child.Ports {
				p.Subtree.Add(&cp.Subtree)
			}
		}
	}
}

func nameN(prefix string, n int) string {
	// 避免 fmt 依赖（仅为保持文件简洁；实际用 fmt 也完全可以）。
	if n == 0 {
		return prefix + "-0"
	}
	var db [12]byte
	i := len(db)
	for n > 0 {
		i--
		db[i] = '0' + byte(n%10)
		n /= 10
	}
	return prefix + "-" + string(db[i:])
}
