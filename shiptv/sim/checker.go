package sim

// Violation 是一次不变量违例：实际收到的频道集合与按真实订阅算出的应收集合不一致，
// 且不在任何协议允许的收敛/超时窗口内。
type Violation struct {
	Tick      int      `json:"tick"`
	Host      HostID   `json:"host"`
	Switch    SwitchID `json:"switch"`
	Port      PortID   `json:"port"`
	Expected  []int    `json:"expected"`
	Actual    []int    `json:"actual"`
	Missing   []int    `json:"missing"`
	Extra     []int    `json:"extra"`
	Reason    string   `json:"reason"`
}

// hostWindow 是检查器为每台主机维护的协议收敛窗口。
type hostWindow struct {
	missingUntil int // 允许"应收但暂时没收到"的截止 tick（收敛窗口）
	extraUntil   int // 允许"收到但已不该收"的截止 tick（离开/老化窗口）
	lastCurrent  FlowID
	lastOnline   bool
	lastAttachOK bool
}

// Checker 独立于交换机 snooping 逻辑，仅依据主机真实订阅和拓扑计算应收集合。
type Checker struct {
	e *Engine

	windows map[HostID]*hostWindow

	// 上一 tick 的交换机离线集合 / 询问者存活集合，用于开收敛窗口
	lastDown      map[SwitchID]bool
	lastQuerier   map[HostID]bool
	lastCable     map[HostID]bool
	lastPower     map[HostID]bool

	// 每台主机到每个源的静态路径（交换机序列），拓扑静态可预计算
	paths map[HostID]map[HostID][]SwitchID

	failoverCount int
	lastActiveQ   HostID
}

func NewChecker(e *Engine) *Checker {
	c := &Checker{
		e:            e,
		windows:      map[HostID]*hostWindow{},
		lastDown:     map[SwitchID]bool{},
		lastQuerier:  map[HostID]bool{},
		lastCable:    map[HostID]bool{},
		lastPower:    map[HostID]bool{},
		paths:        map[HostID]map[HostID][]SwitchID{},
	}
	c.precomputePaths()
	return c
}

// precomputePaths 预计算每台机顶盒到每个源之间经过的交换机序列（沿上联树到 core 再下到源）。
func (c *Checker) precomputePaths() {
	e := c.e
	// 任意主机到 core 的交换机路径
	upPath := func(ep Endpoint) []SwitchID {
		var path []SwitchID
		cur := ep.Switch
		path = append(path, cur)
		for {
			sw := e.Topo.Switches[cur]
			if sw.Uplink < 0 {
				break
			}
			cur = sw.ParentSW
			path = append(path, cur)
		}
		return path
	}
	for _, h := range e.Topo.STBs {
		c.paths[h.ID] = map[HostID][]SwitchID{}
		hp := upPath(h.Attach)
		for _, s := range e.Topo.AllSenders() {
			sp := upPath(s.Attach)
			// 合并：主机侧向上 + core 向下到源（去重公共祖先）
			merged := append([]SwitchID{}, hp...)
			// sp 从源侧交换机到 core，反向接回
			for i := len(sp) - 2; i >= 0; i-- {
				merged = append(merged, sp[i])
			}
			c.paths[h.ID][s.ID] = merged
		}
	}
}

// pathUp 返回主机沿上联方向经过的交换机序列。
func (c *Checker) pathUp(h *Host) []SwitchID {
	var path []SwitchID
	cur := h.Attach.Switch
	path = append(path, cur)
	for {
		sw := c.e.Topo.Switches[cur]
		if sw.Uplink < 0 {
			break
		}
		cur = sw.ParentSW
		path = append(path, cur)
	}
	return path
}

// noteReboot 在交换机重启事件发生时，为其下所有主机开收敛窗口。
func (c *Checker) noteReboot(id SwitchID, tick int) {
	sw := c.e.Topo.Switches[id]
	for _, p := range sw.Ports {
		for hid := range p.Subtree.Members() {
			c.openMissing(HostID(hid), tick, GroupMembershipInterval+QueryInterval, "switch-reboot")
		}
	}
}

func (c *Checker) window(h HostID) *hostWindow {
	w := c.windows[h]
	if w == nil {
		w = &hostWindow{lastCurrent: -2, lastOnline: true, lastAttachOK: true}
		c.windows[h] = w
	}
	return w
}

func (c *Checker) openMissing(h HostID, tick int, dur int, reason string) {
	w := c.window(h)
	if tick+dur > w.missingUntil {
		w.missingUntil = tick + dur
	}
}

func (c *Checker) openExtra(h HostID, tick int, dur int) {
	w := c.window(h)
	if tick+dur > w.extraUntil {
		w.extraUntil = tick + dur
	}
}

// Check 在每个 tick 末执行全网不变量校验。
func (c *Checker) Check(tick int) []Violation {
	e := c.e
	var viols []Violation

	// 1) 依据拓扑/设备状态变化开窗口
	c.detectWindows(tick)

	// 2) 逐主机比较应收 vs 实收
	for _, h := range e.Topo.STBs {
		w := c.window(h.ID)
		expected := c.expectedFlows(h, tick)
		actualSet := e.received[h.ID]
		actual := map[FlowID]bool{}
		for f := range actualSet {
			actual[f] = true
		}

		// 表项上限泛洪口只做"应收 ⊆ 实收"的超集校验
		accessSW := e.Topo.Switches[h.Attach.Switch]
		accessPort := accessSW.Ports[h.Attach.Port]
		floodPort := accessPort.Flooded || accessSW.floodOpen

		var missing, extra []int
		for f := range expected {
			if !actual[f] {
				missing = append(missing, int(f))
			}
		}
		if !floodPort {
			for f := range actual {
				if !expected[f] {
					extra = append(extra, int(f))
				}
			}
		}

		// 窗口豁免
		if len(missing) > 0 && tick <= w.missingUntil {
			missing = nil
		}
		if len(extra) > 0 && tick <= w.extraUntil {
			extra = nil
		}

		if len(missing) > 0 || len(extra) > 0 {
			viols = append(viols, Violation{
				Tick:     tick,
				Host:     h.ID,
				Switch:   h.Attach.Switch,
				Port:     h.Attach.Port,
				Expected: flowKeys(expected),
				Actual:   flowKeys(actual),
				Missing:  missing,
				Extra:    extra,
				Reason:   c.reason(h, tick),
			})
		}

		// 3) 状态变化快照（供下一 tick 开窗）
		w.lastCurrent = h.Current
		w.lastOnline = h.Online()
		w.lastAttachOK = c.attachPathOK(h)
	}

	// 安静期内不应再有任何违例（由调用方在报告里检查 Violation 总数）
	return viols
}

// detectWindows 根据本 tick 观察到的设备/主机状态变化开协议收敛窗口。
func (c *Checker) detectWindows(tick int) {
	e := c.e

	// 交换机离线 -> 恢复：为其下主机开 missing 窗口
	for _, sw := range e.Topo.Switches {
		down := tick < sw.DownUntil
		wasDown := c.lastDown[sw.ID]
		if wasDown && !down {
			for _, p := range sw.Ports {
				for _, hid := range p.Subtree.Members() {
					c.openMissing(HostID(hid), tick, GroupMembershipInterval+QueryInterval, "reboot-recover")
				}
			}
		}
		c.lastDown[sw.ID] = down
	}

	// 询问者有效身份变化（选举/故障切换）：全网开一个查询周期的 missing 窗口
	var active HostID = -1
	for _, q := range e.Topo.Queriers {
		if q.Online() && (active < 0 || q.IP < e.Topo.hostByID[active].IP) {
			active = q.ID
		}
	}
	if c.lastActiveQ >= 0 && active != c.lastActiveQ {
		c.failoverCount++
		for _, h := range e.Topo.STBs {
			c.openMissing(h.ID, tick, QueryInterval+QueryResponseInterval, "querier-failover")
		}
	}
	c.lastActiveQ = active

	// 主机网线/电源变化、换台
	for _, h := range e.Topo.STBs {
		w := c.window(h.ID)
		online := h.Online()
		attachOK := c.attachPathOK(h)

		// 换台/加入：新台允许收敛延迟；旧台允许 LMQ/老化窗口的多余流量
		if w.lastCurrent != h.Current {
			if h.Current >= 0 && online {
				if w.lastCurrent < 0 {
					// 首次加入（从无订阅到有订阅）：大型树上报告要逐跳学习、
					// 数据逐跳下行，给完整组成员间隔级别的收敛窗口。
					c.openMissing(h.ID, tick, GroupMembershipInterval+QueryInterval, "initial-join")
				} else {
					// 稳态换台：表项多已存在，只需查询响应级别的短窗口
					c.openMissing(h.ID, tick, QueryInterval+QueryResponseInterval, "zap")
				}
			}
			if w.lastCurrent >= 0 {
				c.openExtra(h.ID, tick, LastMemberQueryTime+2)
			}
		}
		// 重新在线 / 链路恢复
		if online && attachOK && (!w.lastOnline || !w.lastAttachOK) {
			c.openMissing(h.ID, tick, GroupMembershipInterval+QueryInterval, "link/host-recover")
		}
		// 静默下线（不拔线、不发离开）：上游靠老化，允许一个老化窗口的多余流量
		if w.lastOnline && !online {
			c.openExtra(h.ID, tick, GroupMembershipInterval+QueryResponseInterval)
		}
	}
}

// attachPathOK 判断主机到 core 的整条交换机路径当前是否都在线。
func (c *Checker) attachPathOK(h *Host) bool {
	for _, sid := range c.pathUp(h) {
		if c.e.Tick < c.e.Topo.Switches[sid].DownUntil {
			return false
		}
	}
	return true
}

// expectedFlows 独立计算某台主机在当前 tick 应当收到的频道集合。
func (c *Checker) expectedFlows(h *Host, tick int) map[FlowID]bool {
	out := map[FlowID]bool{}
	if !h.Online() || h.Current < 0 || !c.attachPathOK(h) {
		return out
	}
	fl := h.Current
	primary := c.e.Topo.PrimarySource[fl]
	senders := make([]*Host, 0, 2)
	for _, s := range c.e.Topo.AllSenders() {
		if s.Online() && s.Sending[fl] && c.pathClear(h, s) {
			senders = append(senders, s)
		}
	}
	if len(senders) == 0 {
		return out
	}
	// 复现交换机的源选择（先到先得 + 冲突时保留先学端口）：
	// 以 core 实际学到的 SourcePort/SourceIP 为准，找到对应发送主机。
	// 这样 checker 与数据面严格同源，不会因双源/换源产生分歧。
	var chosen *Host
	core := c.e.Topo.Switches[0]
	if learnedPort, ok := core.SourcePort[fl]; ok {
		learnedIP := core.SourceIP[fl]
		for _, s := range senders {
			if s.Attach == (Endpoint{core.ID, learnedPort}) && s.IP == learnedIP {
				chosen = s
				break
			}
		}
	}
	if chosen == nil {
		// core 尚未学到源端口（首包前的一瞬）：主源优先，否则唯一发送者
		for _, s := range senders {
			if s.ID == primary.ID {
				chosen = s
				break
			}
		}
		if chosen == nil {
			if len(senders) != 1 {
				return out
			}
			chosen = senders[0]
		}
	}
	// SSM 主机只收主源 IP 的流；换源期间源 IP 不匹配时在网卡处被丢弃
	if h.UseSSM && chosen.IP != primary.IP {
		return out
	}
	out[fl] = true
	return out
}

// sourceConflict 判断一个频道当前是否有两个不同接入端口的在线源同时在发。
func (c *Checker) sourceConflict(fl FlowID) bool {
	ports := map[Endpoint]bool{}
	for _, s := range c.e.Topo.AllSenders() {
		if s.Online() && s.Sending[fl] {
			ports[s.Attach] = true
		}
	}
	return len(ports) > 1
}

// pathClear 判断主机到指定源的预计算路径上交换机是否全部在线。
func (c *Checker) pathClear(h *Host, s *Host) bool {
	path := c.paths[h.ID][s.ID]
	for _, sid := range path {
		if c.e.Tick < c.e.Topo.Switches[sid].DownUntil {
			return false
		}
	}
	return true
}

func (c *Checker) reason(h *Host, tick int) string {
	w := c.window(h.ID)
	if tick <= w.missingUntil {
		return "outside-convergence-window(missing)"
	}
	if tick <= w.extraUntil {
		return "outside-aging-window(extra)"
	}
	return "steady-state-mismatch"
}

func flowKeys(m map[FlowID]bool) []int {
	out := make([]int, 0, len(m))
	for f := range m {
		out = append(out, int(f))
	}
	// 固定顺序，违例输出可复现
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}
