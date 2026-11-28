package sim

// inboxPackets 取出该交换机本 tick 待处理报文（重启期间不收任何报文）。
func (sw *Switch) inboxPackets(e *Engine) []*Packet {
	return e.inbox[sw.ID]
}

// switchTimerTick 处理交换机每 tick 的定时器：令牌桶、mrouter 老化、
// 成员老化、源老化、LMQ 倒计时、无询问者 fail-open。
func (e *Engine) switchTimerTick(sw *Switch) {
	for _, p := range sw.Ports {
		// 令牌桶补充（按端口规模自适应的速率与上限）
		p.RefillAccum++
		if p.RefillAccum >= RateRefillEvery {
			p.RefillAccum = 0
			p.Tokens += p.RateRefill
			if p.Tokens > p.RateCapacity {
				p.Tokens = p.RateCapacity
			}
		}
		// mrouter 口老化
		if p.MRouterTimer > 0 {
			p.MRouterTimer--
		}
		// 源学习老化（有序遍历，保证删除顺序可复现）
		for _, fl := range sortedFlowIDs(p.SourceTimers) {
			p.SourceTimers[fl]--
			if p.SourceTimers[fl] <= 0 {
				delete(p.SourceTimers, fl)
				delete(p.LearnedSources, fl)
				delete(p.LastDataTick, fl)
				// 若这正是全局源端口，清掉（数据面随后按未知组播处理）
				if sp, ok := sw.SourcePort[fl]; ok && sp == portIDOf(sw, p) {
					delete(sw.SourcePort, fl)
					delete(sw.SourceIP, fl)
				}
			}
		}
	}

	// 成员逐主机老化（频道、端口均有序）
	for _, fl := range sortedFlowIDs(sw.FlowPorts) {
		pmap := sw.FlowPorts[fl]
		for _, pid := range sortedPortIDs(pmap) {
			e.ageEntry(sw, fl, pid, pmap[pid])
		}
	}

	// 双源冲突老化：每 tick 无条件复核，冲突源短超时内没来流就清除，
	// 不依赖该流数据包是否仍到达本机（避免主源路径受阻时冲突标记永久卡死）。
	for _, fl := range sortedFlowIDs(sw.Conflicts) {
		c := sw.Conflicts[fl]
		if c.Reason == "duplicate-source" && e.Tick-c.LastSeen > ConflictTimeout {
			delete(sw.Conflicts, fl)
			if sp, ok := sw.SourcePort[fl]; ok && sp == c.OtherPort {
				delete(sw.SourcePort, fl)
				delete(sw.SourceIP, fl)
			}
		}
	}

	// LMQ 倒计时（有序）
	for _, fl := range sortedFlowIDs(sw.LMQ) {
		lmq := sw.LMQ[fl]
		lmq.Remaining--
		if lmq.Remaining > 0 {
			continue
		}
		// 询问窗口结束仍无人报告 -> 真正删除发起离开端口的表项并停发
		if lmq.Reported {
			delete(sw.LMQ, fl)
			continue
		}
		if pmap := sw.FlowPorts[fl]; pmap != nil {
			if entry := pmap[lmq.Port]; entry != nil && entry.empty() {
				e.removeMember(sw, fl, lmq.Port)
			}
		}
		delete(sw.LMQ, fl)
	}

	// 无询问者 fail-open：所有 mrouter 口都老化完且从未/长期听不到查询
	if sw.QuerierSeen {
		anyMRouter := false
		for _, p := range sw.Ports {
			if p.MRouterTimer > 0 {
				anyMRouter = true
			}
		}
		sw.NoQTimer++
		if !anyMRouter && sw.NoQTimer >= NoQuerierFloodAfter {
			if !sw.floodOpen {
				sw.floodOpen = true
				e.alert(sw, -1, -1, "crit", "no-querier-flood",
					"询问者超时未恢复，组播进入 fail-open 泛洪模式以保证电视不中断")
			}
		}
	}
}

func portIDOf(sw *Switch, target *Port) PortID {
	for pid, p := range sw.Ports {
		if p == target {
			return PortID(pid)
		}
	}
	return -1
}

// ageEntry 逐主机老化一个成员表项（有序遍历，保证可复现）。
func (e *Engine) ageEntry(sw *Switch, fl FlowID, pid PortID, m *memberEntry) {
	for _, hid := range sortedHostIDs(m.WildcardAge) {
		t := m.WildcardAge[hid] - 1
		if t <= 0 {
			m.Wildcard.Clear(hid)
			delete(m.WildcardAge, hid)
		} else {
			m.WildcardAge[hid] = t
		}
	}
	for _, src := range sortedUint32(m.SSMAge) {
		ages := m.SSMAge[src]
		b := m.SSM[src]
		for _, hid := range sortedHostIDs(ages) {
			t := ages[hid] - 1
			if t <= 0 {
				if b != nil {
					b.Clear(hid)
				}
				delete(ages, hid)
			} else {
				ages[hid] = t
			}
		}
		if len(ages) == 0 {
			delete(m.SSM, src)
			delete(m.SSMAge, src)
		}
	}
	if m.empty() {
		e.removeMember(sw, fl, pid)
	}
}

// removeMember 删除一个 (端口,频道) 表项并复核该端口泛洪兜底状态。
func (e *Engine) removeMember(sw *Switch, fl FlowID, pid PortID) {
	if pmap := sw.FlowPorts[fl]; pmap != nil {
		delete(pmap, pid)
		if len(pmap) == 0 {
			delete(sw.FlowPorts, fl)
		}
	}
	port := sw.Ports[pid]
	if port.Flooded && len(port.Members) < sw.MaxEntriesPerPort {
		port.Flooded = false
		e.alert(sw, pid, fl, "warn", "flood-recover",
			"端口订阅数回落至上限以内，退出泛洪兜底，恢复精确转发")
	}
}

// switchReceive 是交换机处理任意入站报文的总入口。
func (e *Engine) switchReceive(sw *Switch, pkt *Packet, ts *TickStat) {
	port := sw.Ports[pkt.IngressPort]

	// 1) 畸形报文：直接丢弃，绝不建立任何转发状态
	if pkt.Malformed {
		port.Stats.MalformedDropped++
		port.Stats.CtrlDropped++
		ts.CtrlPackets++
		return
	}

	if pkt.Kind == PktData {
		port.Stats.DataIn++
		ts.DataPackets++
		e.handleData(sw, pkt, port, ts)
		return
	}

	// 2) 控制报文限速（令牌桶），超限直接丢，不查状态不建表
	ts.CtrlPackets++
	if port.Tokens <= 0 {
		port.Stats.CtrlDropped++
		return
	}
	port.Tokens--
	port.Stats.CtrlIn++

	switch pkt.Kind {
	case PktGeneralQuery:
		e.handleGeneralQuery(sw, pkt, port)
	case PktGroupQuery:
		e.handleGroupQuery(sw, pkt, port)
	case PktReport:
		e.handleReport(sw, pkt, port, ts)
	case PktLeave:
		e.handleLeave(sw, pkt, port, ts)
	}
}

// ---- 查询处理 ----

func (e *Engine) handleGeneralQuery(sw *Switch, pkt *Packet, in *Port) {
	// 听到询问者：入端口标记为 mrouter 口并刷新老化
	in.MRouterTimer = MrouterPortLifetime
	sw.QuerierSeen = true
	sw.NoQTimer = 0
	if sw.floodOpen {
		sw.floodOpen = false
		e.alert(sw, pkt.IngressPort, -1, "warn", "querier-recovered",
			"重新听到询问者，退出 fail-open 泛洪，恢复精确转发")
	}
	// 通用查询向除入端口外的所有端口洪泛（标准 IGMP 行为）
	e.floodControl(sw, pkt, in)
	// 通用查询刷新所有成员表项老化：共享端口上被报告抑制的机顶盒不会因此被误删，
	// 它们的状态由查询周期保活（真实 snooping 交换机的 group-membership 定时器即如此工作）。
	for _, fl := range sortedFlowIDs(sw.FlowPorts) {
		pmap := sw.FlowPorts[fl]
		for _, pid := range sortedPortIDs(pmap) {
			entry := pmap[pid]
			for _, hid := range sortedHostIDs(entry.WildcardAge) {
				entry.WildcardAge[hid] = GroupMembershipInterval
			}
			for _, src := range sortedUint32(entry.SSMAge) {
				ages := entry.SSMAge[src]
				for _, hid := range sortedHostIDs(ages) {
					ages[hid] = GroupMembershipInterval
				}
			}
		}
	}
	// 通用查询会泛洪到除入端口外的所有端口，因此所有 access 口下的机顶盒
	// 都要安排报告响应（入端口若也是 access，同样包含在内）。
	e.scheduleGeneralQueryResponses(sw)
}

func (e *Engine) handleGroupQuery(sw *Switch, pkt *Packet, in *Port) {
	// GSQ 来自 mrouter 方向：刷新 mrouter 计时
	in.MRouterTimer = MrouterPortLifetime
	// 只往该组的成员端口转发（没有成员则只回 mrouter 方向，不扩散）
	pmap := sw.FlowPorts[pkt.Flow]
	for _, pid := range sortedPortIDs(pmap) {
		if pid == pkt.IngressPort {
			continue
		}
		e.forwardControl(sw, pkt, pid)
		e.schedulePortQueryResponses(sw, pid, pkt.Flow)
	}
}

// scheduleGeneralQueryResponses 为全网卡 access 口下的在线机顶盒安排通用查询响应。
func (e *Engine) scheduleGeneralQueryResponses(sw *Switch) {
	for pid, port := range sw.Ports {
		if port.Kind != PortAccess {
			continue
		}
		e.schedulePortQueryResponses(sw, PortID(pid), -1)
	}
}

// schedulePortQueryResponses 给指定端口下的在线机顶盒安排查询响应时刻。
func (e *Engine) schedulePortQueryResponses(sw *Switch, inPort PortID, fl FlowID) {
	port := sw.Ports[inPort]
	for _, hid := range sortedHostIDKeys(port.Hosts) {
		h := e.Topo.hostByID[hid]
		if !h.Online() || h.Kind != HostSTB || h.Current < 0 {
			continue
		}
		due := e.Tick + 1 + e.RNG.Intn(QueryResponseInterval)
		if fl < 0 {
			h.QueryDue = due
		} else if h.Current == fl {
			h.GSQFlow = fl
			h.GSQDue = due
		}
	}
}

// learnMRouter 动态 mrouter 口发现：从互联链路（上联/下联口）收到成员报告或离开，
// 说明那个方向存在需要接收成员关系的路由器/上游交换机，把入端口学成 mrouter 口。
// access 口不学习（终端主机方向不是 mrouter）。
func (e *Engine) learnMRouter(sw *Switch, in *Port, inPid PortID) {
	if in.Kind == PortUplink || in.Kind == PortDownlink {
		in.MRouterTimer = MrouterPortLifetime
		sw.QuerierSeen = true
	}
}

// ---- 报告（加入）处理 ----

func (e *Engine) handleReport(sw *Switch, pkt *Packet, in *Port, ts *TickStat) {
	// 互联链路上来的报告用于动态 mrouter 口发现（先于伪造校验，端口角色是可信的拓扑信息）
	e.learnMRouter(sw, in, pkt.IngressPort)
	// 伪造校验：入端口下必须真的挂着这台主机（先做范围校验，防止伪造 ID 越界）
	hid := int(pkt.Src)
	if hid < 0 || hid >= sw.HostCap || !in.Subtree.Has(hid) {
		in.Stats.SpoofDropped++
		in.Stats.CtrlDropped++
		e.alert(sw, pkt.IngressPort, pkt.Flow, "warn", "spoof-dropped",
			"端口下不存在该主机的报告已丢弃，未建立任何转发状态")
		return
	}
	// 组号合法性
	if pkt.Flow < 0 || int(pkt.Flow) >= len(e.Topo.Flows) {
		in.Stats.MalformedDropped++
		in.Stats.CtrlDropped++
		return
	}
	if pkt.SSM && pkt.SrcIPFilter == 0 {
		// SSM 报告必须带合法源 IP，否则按畸形丢弃
		in.Stats.MalformedDropped++
		in.Stats.CtrlDropped++
		return
	}
	h := e.Topo.hostByID[pkt.Src]
	if h == nil || !h.Online() {
		in.Stats.SpoofDropped++
		return
	}

	// 表项上限：该端口订阅频道数达到上限 -> 不建表，端口退回泛洪兜底
	if _, exists := in.Members[pkt.Flow]; !exists && len(in.Members) >= sw.MaxEntriesPerPort {
		if !in.Flooded {
			in.Flooded = true
			e.alert(sw, pkt.IngressPort, pkt.Flow, "crit", "port-table-full-flood",
				"端口组播表项达到上限，该端口退回组播泛洪兜底（不丢流量）")
		}
		in.FloodAlerts++
		// 报告仍继续上送 mrouter，但本交换机不建立该表项
		e.forwardToMRouters(sw, pkt, in)
		return
	}

	e.installMembership(sw, pkt, in, hid)
	e.notePortReport(Endpoint{sw.ID, pkt.IngressPort}, pkt.Flow)

	// 报告只往 mrouter 口转发（不向其他成员端口扩散）
	e.forwardToMRouters(sw, pkt, in)

	// 若该口正处于 LMQ，收到报告即取消删除
	if lmq, ok := sw.LMQ[pkt.Flow]; ok {
		lmq.Reported = true
		delete(sw.LMQ, pkt.Flow)
	}
}

// installMembership 建立/刷新 (端口,频道,主机) 成员状态。
func (e *Engine) installMembership(sw *Switch, pkt *Packet, in *Port, hid int) {
	fl := pkt.Flow
	if sw.FlowPorts[fl] == nil {
		sw.FlowPorts[fl] = map[PortID]*memberEntry{}
	}
	pid := pkt.IngressPort
	entry := sw.FlowPorts[fl][pid]
	if entry == nil {
		entry = newMemberEntry(sw.HostCap)
		sw.FlowPorts[fl][pid] = entry
		in.Members[fl] = entry
	}
	if pkt.SSM {
		src := pkt.SrcIPFilter
		b := entry.SSM[src]
		if b == nil {
			b = &Bitset{bits: make([]uint64, (sw.HostCap+63)/64)}
			entry.SSM[src] = b
			entry.SSMAge[src] = map[int]int{}
		}
		b.Set(hid)
		entry.SSMAge[src][hid] = GroupMembershipInterval
	} else {
		entry.Wildcard.Set(hid)
		entry.WildcardAge[hid] = GroupMembershipInterval
	}
}

// ---- 离开处理 ----

func (e *Engine) handleLeave(sw *Switch, pkt *Packet, in *Port, ts *TickStat) {
	e.learnMRouter(sw, in, pkt.IngressPort)
	hid := int(pkt.Src)
	if hid < 0 || hid >= sw.HostCap || !in.Subtree.Has(hid) {
		in.Stats.SpoofDropped++
		in.Stats.CtrlDropped++
		return
	}
	fl := pkt.Flow
	entry := sw.FlowPorts[fl][pkt.IngressPort]
	if entry == nil {
		// 没有表项也把离开上送 mrouter，保证上游能及时收敛
		e.forwardToMRouters(sw, pkt, in)
		return
	}

	// 只删这一台主机的订阅；端口下还有别人就继续转发（最后离开语义）
	if age, ok := entry.WildcardAge[hid]; ok {
		_ = age
		entry.Wildcard.Clear(hid)
		delete(entry.WildcardAge, hid)
	}
	// SSM 主机的离开：从所有源集合里移除该主机（按源 IP 有序）
	for _, src := range sortedUint32(entry.SSM) {
		b := entry.SSM[src]
		if b.Has(hid) {
			b.Clear(hid)
			delete(entry.SSMAge[src], hid)
		}
	}

	if entry.empty() {
		// 端口下确认无人：启动最后成员询问，窗口内保留表项继续转发，
		// 到点仍无报告才真正停发（switchTimerTick 的 LMQ 分支负责删除）。
		sw.LMQ[fl] = &lmqState{
			Flow:      fl,
			Remaining: LastMemberQueryTime,
			Port:      pkt.IngressPort,
		}
		// 由交换机自身向 mrouter 方向发指定组查询
		e.emitGroupQuery(sw, fl)
	}
	// 离开报文继续上送 mrouter
	e.forwardToMRouters(sw, pkt, in)
}

// emitGroupQuery 交换机以询问者代理身份发出指定组查询（朝 mrouter 口）。
func (e *Engine) emitGroupQuery(sw *Switch, fl FlowID) {
	info := e.Topo.Flows[fl]
	pkt := &Packet{
		Kind:  PktGroupQuery,
		Group: info.Group,
		Flow:  fl,
	}
	for pid, p := range sw.Ports {
		if p.MRouterTimer > 0 {
			pkt.IngressSW = sw.ID
			pkt.IngressPort = PortID(pid)
			e.forwardControl(sw, pkt, PortID(pid))
		}
	}
}
