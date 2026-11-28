package sim

// handleData 处理入站组播数据包：源学习/冲突检测 + 出口决策。
func (e *Engine) handleData(sw *Switch, pkt *Packet, in *Port, ts *TickStat) {
	fl := pkt.Flow
	inPid := pkt.IngressPort

	// 冲突老化由 switchTimerTick 每 tick 统一处理，这里只做源学习与冲突检测。
	// ---- 源学习与多源检测 ----
	knownPort, havePort := sw.SourcePort[fl]
	if !havePort {
		sw.SourcePort[fl] = inPid
		sw.SourceIP[fl] = pkt.SrcIP
		in.LastDataTick[fl] = e.Tick
	} else if knownPort != inPid {
		// 同一频道从第二个端口进来。区分两种语义：
		//  A) 原活动端口在短窗口内仍有数据 -> 真正的双源冲突，保留主源、丢弃冲突源，网页标红。
		//  B) 原活动端口超过 SourceActiveWindow 没来数据（主源停发）-> 换源接管，正常转发。
		activePort := sw.Ports[knownPort]
		lastData, seen := activePort.LastDataTick[fl]
		activeRecently := seen && e.Tick-lastData <= SourceActiveWindow
		if !activeRecently {
			// 换源：原源已沉默，新源接管
			oldIP := sw.SourceIP[fl]
			sw.SourcePort[fl] = inPid
			sw.SourceIP[fl] = pkt.SrcIP
			delete(sw.Conflicts, fl)
			sw.Conflicts[fl] = &ConflictInfo{
				Flow:        fl,
				ActivePort:  inPid,
				ActiveIP:    pkt.SrcIP,
				OtherPort:   knownPort,
				OtherIP:     oldIP,
				StartedTick: e.Tick,
				LastSeen:    e.Tick,
				Reason:      "source-switch",
			}
			e.alert(sw, inPid, fl, "warn", "source-switch",
				"频道 "+e.Topo.Flows[fl].Name+" 原源已停，新源从另一端口接管转发")
			in.LearnedSources[fl] = pkt.SrcIP
			in.SourceTimers[fl] = SourceLifetime
			in.LastDataTick[fl] = e.Tick
			// 落到下方正常转发流程
		} else {
			// 双源冲突：两个端口同时在发，保留先学端口，丢弃新端口数据
			c := sw.Conflicts[fl]
			if c == nil || c.Reason != "duplicate-source" {
				sw.Conflicts[fl] = &ConflictInfo{
					Flow:        fl,
					ActivePort:  knownPort,
					ActiveIP:    sw.SourceIP[fl],
					OtherPort:   inPid,
					OtherIP:     pkt.SrcIP,
					StartedTick: e.Tick,
					LastSeen:    e.Tick,
					Reason:      "duplicate-source",
				}
				e.alert(sw, inPid, fl, "crit", "duplicate-source",
					"频道 "+e.Topo.Flows[fl].Name+" 两个端口同时有源，保留主源转发、丢弃冲突源")
			} else {
				c.LastSeen = e.Tick
				c.OtherPort = inPid
				c.OtherIP = pkt.SrcIP
			}
			return // 冲突源的数据不转发
		}
	} else {
		// 同一端口但源 IP 变了：换源（同口换机器），刷新并标记
		if ip := sw.SourceIP[fl]; ip != 0 && ip != pkt.SrcIP {
			sw.Conflicts[fl] = &ConflictInfo{
				Flow:        fl,
				ActivePort:  inPid,
				ActiveIP:    pkt.SrcIP,
				OtherPort:   inPid,
				OtherIP:     ip,
				StartedTick: e.Tick,
				LastSeen:    e.Tick,
				Reason:      "source-switch",
			}
			e.alert(sw, inPid, fl, "warn", "source-switch",
				"频道 "+e.Topo.Flows[fl].Name+" 的源主机发生更换，已切换到新源")
		}
		sw.SourceIP[fl] = pkt.SrcIP
		in.LearnedSources[fl] = pkt.SrcIP
		in.SourceTimers[fl] = SourceLifetime
		in.LastDataTick[fl] = e.Tick
	}

	// 主源（先学端口或换源接管端口）的数据正常转发；冲突源已在上面 return 拦掉
	egress := e.egressPorts(sw, fl, inPid)
	for _, pid := range egress {
		// 同一 tick 同一 (交换机,出端口,频道) 只计一次复制（多源/重复包不重复算）
		key := [3]int{int(sw.ID), int(pid), int(fl)}
		if e.replSeen[key] {
			continue
		}
		e.replSeen[key] = true
		out := sw.Ports[pid]
		out.Stats.DataOut++
		ts.ActualReplications++
		if out.Flooded || sw.floodOpen {
			out.Stats.FloodDataOut++
		}
		e.deliver(sw, pid, pkt, ts)
	}
}

// egressPorts 计算一个频道数据包的出口集合。
func (e *Engine) egressPorts(sw *Switch, fl FlowID, inPid PortID) []PortID {
	// fail-open：无询问者时向除入端口外所有端口泛洪
	if sw.floodOpen {
		return e.allExcept(sw, inPid)
	}

	pmap := sw.FlowPorts[fl]
	var out []PortID

	// 1) 有成员订阅的端口（含 SSM 源过滤），按端口号有序遍历保证可复现
	srcIP := sw.SourceIP[fl]
	for _, pid := range sortedPortIDs(pmap) {
		entry := pmap[pid]
		if pid == inPid {
			continue
		}
		if e.portWantsFlow(entry, srcIP) {
			out = append(out, pid)
		}
	}

	// 2) 表项上限退回泛洪的端口：无条件接收（兜底不丢流量）
	for pid, p := range sw.Ports {
		if PortID(pid) == inPid || !p.Flooded {
			continue
		}
		out = append(out, PortID(pid))
	}

	// 3) mrouter 口：只要本机存在任意成员（或兜底泛洪口），就向上游方向复制
	hasLocalInterest := len(pmap) > 0 || e.anyFlooded(sw)
	if hasLocalInterest {
		for pid, p := range sw.Ports {
			if PortID(pid) == inPid || p.MRouterTimer <= 0 {
				continue
			}
			out = append(out, PortID(pid))
		}
	}
	return dedupPorts(out)
}

// portWantsFlow 判断端口上的订阅在给定源 IP 下是否要这个流。
// 任意源订阅总是要；SSM 订阅只有指定源匹配时才要。
func (e *Engine) portWantsFlow(entry *memberEntry, srcIP uint32) bool {
	if entry.Wildcard.Count() > 0 {
		return true
	}
	for _, src := range sortedUint32(entry.SSM) {
		if src == srcIP {
			return true
		}
	}
	return false
}

func (e *Engine) anyFlooded(sw *Switch) bool {
	for _, p := range sw.Ports {
		if p.Flooded {
			return true
		}
	}
	return false
}

func (e *Engine) allExcept(sw *Switch, inPid PortID) []PortID {
	var out []PortID
	for pid := range sw.Ports {
		if PortID(pid) != inPid {
			out = append(out, PortID(pid))
		}
	}
	return out
}

func dedupPorts(xs []PortID) []PortID {
	seen := map[PortID]bool{}
	out := xs[:0]
	for _, x := range xs {
		if !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	return out
}

// deliver 把数据包从指定端口发出：连交换机则进对端队列，连主机则按网卡过滤交付。
func (e *Engine) deliver(sw *Switch, pid PortID, pkt *Packet, ts *TickStat) {
	port := sw.Ports[pid]
	remote, isLink := e.Topo.Links[Endpoint{sw.ID, pid}]
	if isLink {
		// 跨交换机链路：对端交换机若在线则入队，链路延迟 1 tick
		remoteSW := e.Topo.Switches[remote.Switch]
		if e.Tick >= remoteSW.DownUntil {
			fwd := *pkt
			fwd.IngressSW = remote.Switch
			fwd.IngressPort = remote.Port
			e.inbox[remote.Switch] = append(e.inbox[remote.Switch], &fwd)
		}
		return
	}
	// access 口：交付给直挂在线主机，由主机网卡做最终过滤（按主机 ID 有序，保证可复现）
	for _, hid := range sortedHostIDKeys(port.Hosts) {
		h := e.Topo.hostByID[hid]
		if !h.Online() {
			continue
		}
		if !e.hostAccepts(h, pkt) {
			continue
		}
		e.recordDelivery(h, pkt)
	}
}

// hostAccepts 模拟机顶盒网卡：只把本机当前订阅的流交给上层；
// SSM 模式下还要校验源 IP，别的源发的同号频道在网卡处被丢弃。
func (e *Engine) hostAccepts(h *Host, pkt *Packet) bool {
	if h.Kind != HostSTB {
		return false
	}
	if h.Current != pkt.Flow {
		return false
	}
	if h.UseSSM && pkt.SrcIP != e.Topo.PrimarySource[pkt.Flow].IP {
		return false
	}
	return true
}

// recordDelivery 记录主机本 tick 收包、累计计数并解析换台延迟。
func (e *Engine) recordDelivery(h *Host, pkt *Packet) {
	if e.received[h.ID] == nil {
		e.received[h.ID] = map[FlowID]bool{}
	}
	e.received[h.ID][pkt.Flow] = true
	e.hostDataCount[h.ID]++
	start, hasStart := h.PendingStart[pkt.Flow]
	if hasStart {
		latency := e.Tick - start
		if latency < 1 {
			// 报告与上一 tick 在途数据同 tick：首包从下一 tick 起算，保证延迟至少一个处理周期
			latency = 1
		}
		e.resolveLatency(h, pkt.Flow, latency)
	}
}

// resolveLatency 关闭一条换台延迟样本。latency<0 表示等待失败。
func (e *Engine) resolveLatency(h *Host, fl FlowID, latency int) {
	if _, pending := h.PendingStart[fl]; !pending {
		return
	}
	delete(h.Pending, fl)
	delete(h.PendingStart, fl)
	delete(h.retryCount, fl)
	// 找到该主机+频道最近一条未完成样本并补全
	for i := len(e.Latencies) - 1; i >= 0; i-- {
		s := &e.Latencies[i]
		if s.Host == h.ID && s.Flow == fl && !s.Complete {
			s.Complete = latency >= 0
			s.Latency = latency
			return
		}
	}
}

// ---- 控制报文转发 ----

// forwardControl 把控制报文从指定端口发出（主机侧不做主机过滤，交换侧入队）。
func (e *Engine) forwardControl(sw *Switch, pkt *Packet, outPid PortID) {
	remote, isLink := e.Topo.Links[Endpoint{sw.ID, outPid}]
	if !isLink {
		// 发给主机：通用/组查询直接触达端口下机顶盒，由 scheduleQueryResponses 处理计时
		return
	}
	remoteSW := e.Topo.Switches[remote.Switch]
	if e.Tick < remoteSW.DownUntil {
		return
	}
	fwd := *pkt
	fwd.IngressSW = remote.Switch
	fwd.IngressPort = remote.Port
	e.inbox[remote.Switch] = append(e.inbox[remote.Switch], &fwd)
}

// floodControl 控制报文向除入端口外的所有端口扩散（查询用）。
func (e *Engine) floodControl(sw *Switch, pkt *Packet, in *Port) {
	for pid := range sw.Ports {
		if PortID(pid) == pkt.IngressPort {
			continue
		}
		e.forwardControl(sw, pkt, PortID(pid))
	}
}

// forwardToMRouters 报告/离开只发往 mrouter 口（朝询问者/核心方向）。
func (e *Engine) forwardToMRouters(sw *Switch, pkt *Packet, in *Port) {
	for pid, p := range sw.Ports {
		if PortID(pid) == pkt.IngressPort || p.MRouterTimer <= 0 {
			continue
		}
		e.forwardControl(sw, pkt, PortID(pid))
	}
}
