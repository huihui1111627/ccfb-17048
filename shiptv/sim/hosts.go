package sim

// hostSourceTick 频道源每个 tick 对每个在发频道发一个数据包（按频道有序，保证可复现）。
func (e *Engine) hostSourceTick(h *Host) {
	for _, fl := range sortedFlowIDs(h.Sending) {
		on := h.Sending[fl]
		if !on {
			continue
		}
		info := e.Topo.Flows[fl]
		pkt := &Packet{
			Kind:        PktData,
			Src:         h.ID,
			SrcIP:       h.IP,
			Group:       info.Group,
			Flow:        fl,
			IngressSW:   h.Attach.Switch,
			IngressPort: h.Attach.Port,
		}
		e.dispatch(h, pkt)
	}
}

// hostQuerierTick 模拟 IGMP 询问者：启动查询 + 周期通用查询 + 基于最小 IP 的选举。
func (e *Engine) hostQuerierTick(h *Host) {
	tick := e.Tick
	// 选举：在线询问者里 IP 最小者为有效询问者
	activeIP := uint32(0)
	for _, q := range e.Topo.Queriers {
		if q.Online() && (activeIP == 0 || q.IP < activeIP) {
			activeIP = q.IP
		}
	}
	h.IsActive = activeIP != 0 && h.IP == activeIP
	if !h.IsActive {
		return
	}

	// 启动阶段：StartupQueryCount 个查询按 StartupQueryInterval 间隔连发；
	// 之后进入 QueryInterval 周期。恢复上电时 StartupSent 已被清零。
	if h.StartupSent < StartupQueryCount {
		if h.StartupSent == 0 || tick-h.lastQueryTick >= StartupQueryInterval {
			e.sendGeneralQuery(h)
			h.StartupSent++
			h.lastQueryTick = tick
		}
		return
	}
	if tick-h.lastQueryTick >= QueryInterval {
		e.sendGeneralQuery(h)
		h.lastQueryTick = tick
	}
}

func (e *Engine) sendGeneralQuery(h *Host) {
	pkt := &Packet{
		Kind:        PktGeneralQuery,
		Src:         h.ID,
		SrcIP:       h.IP,
		Flow:        -1,
		IngressSW:   h.Attach.Switch,
		IngressPort: h.Attach.Port,
	}
	e.dispatch(h, pkt)
}

// hostSTBTick 机顶盒：响应查询（带抑制）、GSQ 响应、未收到流时重发加入。
func (e *Engine) hostSTBTick(h *Host) {
	tick := e.Tick

	// 通用查询响应：随机 1..QRI tick 内发当前频道报告（保活，不计换台延迟）
	if h.QueryDue >= 0 && tick >= h.QueryDue {
		h.QueryDue = -1
		if h.Current >= 0 {
			// 报告抑制：同一端口已有别的盒子为同频道发过报告，则跳过
			if !e.suppressed(h, h.Current) {
				e.sendReportInternal(h, h.Current, false)
			}
		}
	}

	// 指定组查询响应（保活，不计换台延迟）
	if h.GSQFlow >= 0 && tick >= h.GSQDue {
		fl := h.GSQFlow
		h.GSQFlow = -1
		if h.Current == fl && !e.suppressed(h, fl) {
			e.sendReportInternal(h, fl, false)
		}
	}

	// 加入重传：发出加入后 2*QRI 还没收到首包，重发一次（最多 3 次），按频道有序
	for _, fl := range sortedFlowIDs(h.Pending) {
		start := h.Pending[fl]
		if tick-start > QueryResponseInterval*2 {
			rc := h.retryCount[fl]
			if rc < 3 {
				h.retryCount[fl] = rc + 1
				e.sendReportInternal(h, fl, false) // 重传保活，不重复计延迟
			} else {
				// 重传耗尽仍无画面：放弃等待，避免延迟样本悬挂
				delete(h.Pending, fl)
				delete(h.retryCount, fl)
				e.resolveLatency(h, fl, -1)
			}
		}
	}
}

// suppressed 实现共享端口报告抑制：本 tick 内同端口已有同频道报告。
func (e *Engine) suppressed(h *Host, fl FlowID) bool {
	key := [2]int{int(h.Attach.Switch), int(h.Attach.Port)}
	flows, ok := e.portReports[key]
	if !ok {
		return false
	}
	return flows[fl]
}

// notePortReport 由 switchReceive 在报告成功处理后调用，登记本 tick 抑制信息。
func (e *Engine) notePortReport(ep Endpoint, fl FlowID) {
	key := [2]int{int(ep.Switch), int(ep.Port)}
	if e.portReports == nil {
		e.portReports = map[[2]int]map[FlowID]bool{}
	}
	if e.portReports[key] == nil {
		e.portReports[key] = map[FlowID]bool{}
	}
	e.portReports[key][fl] = true
}
