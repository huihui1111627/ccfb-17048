package sim

// scenarioEvents 每 tick 按固定概率注入扰动事件。所有随机数都走同一个固定种子 RNG。
func (e *Engine) scenarioEvents(tick int) {
	n := e.RNG.Intn(e.MaxEventsPerTick + 1)
	for i := 0; i < n; i++ {
		// 权重式挑选事件类型
		switch r := e.RNG.Intn(100); {
		case r < 42:
			e.evZap()
		case r < 55:
			e.evPowerOff()
		case r < 66:
			e.evPowerOn()
		case r < 74:
			e.evCablePull()
		case r < 82:
			e.evCableBack()
		case r < 90:
			e.evSwitchReboot()
		case r < 94:
			e.evQuerierKill()
		case r < 97:
			e.evSourceChange()
		default:
			e.evRogueReport()
		}
	}
	// 双源冲突独立低频触发（网页需要明确标出这种状态）
	if e.RNG.Chance(0.004) {
		e.evDuplicateSource()
	}
}

// evZap 开机的机顶盒换台。
func (e *Engine) evZap() {
	stbs := e.Topo.STBs
	h := stbs[e.RNG.Intn(len(stbs))]
	if !h.Online() {
		return
	}
	ch := FlowID(e.RNG.Intn(e.Topo.Config.ChannelCount))
	if ch == h.Current {
		return
	}
	e.zap(h, ch)
}

// evPowerOff 关机：发离开后下线（部分直接断电，不发离开，由老化兜底）。
func (e *Engine) evPowerOff() {
	h := e.Topo.STBs[e.RNG.Intn(len(e.Topo.STBs))]
	if !h.Powered {
		return
	}
	graceful := e.RNG.Chance(0.7)
	if graceful {
		e.leaveChannel(h)
	}
	h.Powered = false
	h.Current = -1
	e.logEvent("stb-power-off", h.Name, gracefulStr(graceful))
}

// evPowerOn 开机并随机选台。
func (e *Engine) evPowerOn() {
	h := e.Topo.STBs[e.RNG.Intn(len(e.Topo.STBs))]
	if h.Powered || !h.CableUp {
		return
	}
	h.Powered = true
	ch := FlowID(e.RNG.Intn(e.Topo.Config.ChannelCount))
	e.scheduleSimple(e.Tick+1+e.RNG.Intn(5), func() {
		if h.Online() {
			e.joinChannel(h, ch)
		}
	})
	e.logEvent("stb-power-on", h.Name, flowName(e, ch))
}

// evCablePull 拔线：物理链路断开，主机静默（报文进不来），交换机侧靠老化恢复。
func (e *Engine) evCablePull() {
	h := e.Topo.STBs[e.RNG.Intn(len(e.Topo.STBs))]
	if !h.CableUp {
		return
	}
	h.CableUp = false
	e.logEvent("cable-pull", h.Name, "")
}

// evCableBack 插回网线：主机重新发加入。
func (e *Engine) evCableBack() {
	h := e.Topo.STBs[e.RNG.Intn(len(e.Topo.STBs))]
	if h.CableUp || !h.Powered {
		return
	}
	h.CableUp = true
	ch := FlowID(e.RNG.Intn(e.Topo.Config.ChannelCount))
	h.Current = ch
	e.scheduleSimple(e.Tick+1, func() {
		if h.Online() {
			e.sendReport(h, ch)
		}
	})
	e.logEvent("cable-back", h.Name, flowName(e, ch))
}

// evSwitchReboot 交换机随机重启：动态 snooping 状态全清，靠询问周期重新学习。
func (e *Engine) evSwitchReboot() {
	// 不重启 core（避免同时干掉所有询问者/源，那个场景由 querier 事件单独覆盖）
	candidates := e.Topo.Switches[1:]
	sw := candidates[e.RNG.Intn(len(candidates))]
	if sw.DownUntil > e.Tick {
		return
	}
	sw.RestartCount++
	sw.DownUntil = e.Tick + SwitchRebootTicks
	e.checker.noteReboot(sw.ID, e.Tick)
	e.logEvent("switch-reboot", sw.Name, "")
}

// evQuerierKill 询问者故障 / 恢复（主备切换）。
func (e *Engine) evQuerierKill() {
	alive := []*Host{}
	for _, q := range e.Topo.Queriers {
		if q.Powered {
			alive = append(alive, q)
		}
	}
	// 永远保留至少一个在线询问者：避免随机事件把主备同时杀到仿真结束，
	// 导致全网 mrouter 老化、只能靠 fail-open 泛洪兜底。
	if len(alive) <= 1 {
		return
	}
	q := alive[e.RNG.Intn(len(alive))]
	q.Powered = false
	e.logEvent("querier-down", q.Name, "")
	// 一段时间后恢复（固定 6 个查询周期，保证在仿真窗口内收敛）
	recoverAt := e.Tick + QueryInterval*6
	e.scheduleSimple(recoverAt, func() {
		q.Powered = true
		q.StartupSent = 0
		e.logEvent("querier-recover", q.Name, "")
	})
}

// evSourceChange 换源：主源停发，备用源用"同组不同 IP"接管。
func (e *Engine) evSourceChange() {
	fl := e.Topo.Flows[e.RNG.Intn(len(e.Topo.Flows))]
	primary := e.Topo.PrimarySource[fl.ID]
	if !primary.Online() || !primary.Sending[fl.ID] {
		return
	}
	spare := e.Topo.Spares[e.RNG.Intn(len(e.Topo.Spares))]
	if !spare.Online() || spare.Sending[fl.ID] {
		return
	}
	primary.Sending[fl.ID] = false
	spare.Sending[fl.ID] = true
	e.logEvent("source-switch", fl.Name, primary.Name+" -> "+spare.Name)
	// 8 个查询周期后主源恢复、备用源退出
	e.scheduleSimple(e.Tick+QueryInterval*8, func() {
		primary.Sending[fl.ID] = true
		spare.Sending[fl.ID] = false
		e.logEvent("source-restore", fl.Name, primary.Name)
	})
}

// evDuplicateSource 双源：备用源抢在主源不停的情况下同时发同号频道。
func (e *Engine) evDuplicateSource() {
	fl := e.Topo.Flows[e.RNG.Intn(len(e.Topo.Flows))]
	primary := e.Topo.PrimarySource[fl.ID]
	if !primary.Online() || !primary.Sending[fl.ID] {
		return
	}
	spare := e.Topo.Spares[e.RNG.Intn(len(e.Topo.Spares))]
	if !spare.Online() || spare.Sending[fl.ID] {
		return
	}
	spare.Sending[fl.ID] = true
	e.logEvent("duplicate-source", fl.Name, primary.Name+" + "+spare.Name)
	dur := QueryInterval * 3
	e.scheduleSimple(e.Tick+dur, func() {
		spare.Sending[fl.ID] = false
	})
}

// quiesceSources 在进入安静期时调用：停掉所有备用源的临时发送，
// 让安静期回到"每个频道仅主源在发"的干净稳态，便于检验协议能否完全收敛。
func (e *Engine) quiesceSources() {
	for _, sp := range e.Topo.Spares {
		for fl := range sp.Sending {
			sp.Sending[fl] = false
		}
	}
	e.logEvent("quiesce", "all-spares", "备用源停发，进入安静收敛期")
}

// evRogueReport 伪造/畸形报告：端口下根本不存在的主机，或字段非法。
func (e *Engine) evRogueReport() {
	sw := e.Topo.Switches[e.RNG.Intn(len(e.Topo.Switches))]
	if sw.DownUntil > e.Tick {
		return
	}
	// 选一个 access 口
	var ports []PortID
	for pid, p := range sw.Ports {
		if p.Kind == PortAccess {
			ports = append(ports, PortID(pid))
		}
	}
	if len(ports) == 0 {
		return
	}
	pid := ports[e.RNG.Intn(len(ports))]
	ch := FlowID(e.RNG.Intn(e.Topo.Config.ChannelCount))
	malformed := e.RNG.Chance(0.4)
	pkt := &Packet{
		Kind:        PktReport,
		Src:         HostID(900000 + e.RNG.Intn(100000)), // 不存在的主机 ID
		SrcIP:       172<<24 | uint32(e.RNG.Intn(1<<20)),
		Group:       e.Topo.Flows[ch].Group,
		Flow:        ch,
		Malformed:   malformed,
		IngressSW:   sw.ID,
		IngressPort: pid,
	}
	if malformed {
		// 畸形：组号也给成非法值
		pkt.Group = 0
		pkt.Flow = -1
	}
	e.inbox[sw.ID] = append(e.inbox[sw.ID], pkt)
	e.logEvent("rogue-report", sw.Name, "port "+itoa(int(pid))+" malformed="+boolStr(malformed))
}

// ---- 主机组播操作 ----

// zap 换台 = 离开旧频道 + 加入新频道，记录换台延迟起点。
func (e *Engine) zap(h *Host, ch FlowID) {
	if h.Current >= 0 {
		e.leaveChannel(h)
	}
	e.joinChannel(h, ch)
	e.logEvent("zap", h.Name, flowName(e, ch))
}

func (e *Engine) joinChannel(h *Host, ch FlowID) {
	h.Current = ch
	e.sendReport(h, ch)
}

func (e *Engine) leaveChannel(h *Host) {
	if h.Current < 0 || !h.Online() {
		h.Current = -1
		return
	}
	ch := h.Current
	fl := e.Topo.Flows[ch]
	pkt := &Packet{
		Kind:        PktLeave,
		Src:         h.ID,
		SrcIP:       h.IP,
		Group:       fl.Group,
		Flow:        ch,
		IngressSW:   h.Attach.Switch,
		IngressPort: h.Attach.Port,
	}
	e.dispatch(h, pkt)
	delete(h.Pending, ch)
	h.Current = -1
}

// sendReport 机顶盒发加入（SSM 机顶盒带主源 IP 做源过滤）。
// 这是真实换台/开机入口，会建立换台延迟样本。
func (e *Engine) sendReport(h *Host, ch FlowID) {
	e.sendReportInternal(h, ch, true)
}

// sendReportInternal 发送报告；isJoin=true 表示一次新的换台/开机（建立延迟样本），
// false 表示查询响应或重传的保活报告（不产生新的换台延迟样本）。
func (e *Engine) sendReportInternal(h *Host, ch FlowID, isJoin bool) {
	fl := e.Topo.Flows[ch]
	pkt := &Packet{
		Kind:        PktReport,
		Src:         h.ID,
		SrcIP:       h.IP,
		Group:       fl.Group,
		Flow:        ch,
		IngressSW:   h.Attach.Switch,
		IngressPort: h.Attach.Port,
	}
	if h.UseSSM {
		pkt.SSM = true
		pkt.SrcIPFilter = e.Topo.PrimarySource[ch].IP
	}
	if isJoin {
		// 仅真实换台/开机建立延迟样本并记录起点；保活报告不重置、不重复计数，
		// 否则周期性查询报告会在已收流时瞬间闭合，伪造出 0 延迟。
		if _, pending := h.PendingStart[ch]; !pending {
			h.PendingStart[ch] = e.Tick
			e.Latencies = append(e.Latencies, LatencySample{Tick: e.Tick, Host: h.ID, Flow: ch, Complete: false})
		}
	}
	h.Pending[ch] = e.Tick
	e.dispatch(h, pkt)
}

// dispatch 把主机发出的报文放进首跳交换机队列（下一个 tick 处理）。
// 离线（拔线/关机/交换机重启中）时直接消失，符合物理链路语义。
func (e *Engine) dispatch(h *Host, pkt *Packet) {
	if !h.Online() {
		return
	}
	sw := e.Topo.Switches[h.Attach.Switch]
	if e.Tick < sw.DownUntil {
		return
	}
	e.inbox[sw.ID] = append(e.inbox[sw.ID], pkt)
}

func (e *Engine) logEvent(kind, target, detail string) {
	e.Events = append(e.Events, EventLog{Tick: e.Tick, Kind: kind, Target: target, Detail: detail})
}

func gracefulStr(g bool) string {
	if g {
		return "graceful-leave"
	}
	return "silent-power-off"
}

func flowName(e *Engine, f FlowID) string {
	if f < 0 || int(f) >= len(e.Topo.Flows) {
		return "-"
	}
	return e.Topo.Flows[f].Name
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [12]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = '0' + byte(n%10)
		n /= 10
	}
	return string(b[i:])
}

func boolStr(b bool) string {
	if b {
		return "true"
	}
	return "false"
}
