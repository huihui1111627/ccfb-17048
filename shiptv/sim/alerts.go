package sim

// alert 记录一条交换机告警。同类 (交换机,端口,code) 告警在冷却期内合并，避免刷屏。
func (e *Engine) alert(sw *Switch, port PortID, fl FlowID, severity, code, msg string) {
	key := string(rune(sw.ID)) + "/" + string(rune(port)) + "/" + code
	if last, ok := e.alertDedup[key]; ok && e.Tick-last < QueryInterval {
		return
	}
	e.alertDedup[key] = e.Tick
	e.Alerts = append(e.Alerts, Alert{
		Tick:     e.Tick,
		Severity: severity,
		Code:     code,
		Switch:   sw.ID,
		Port:     port,
		Flow:     fl,
		Message:  msg,
	})
}

// resetDynamicState 在交换机重启恢复时调用：所有靠监听学到的状态全部清空，
// 之后只靠询问周期内的报告重新学习，恢复正确的转发状态。
func (sw *Switch) resetDynamicState(hostCap int) {
	for _, p := range sw.Ports {
		p.Members = map[FlowID]*memberEntry{}
		p.Flooded = false
		p.FloodAlerts = 0
		p.MRouterTimer = 0
		p.LearnedSources = map[FlowID]uint32{}
		p.SourceTimers = map[FlowID]int{}
		p.LastDataTick = map[FlowID]int{}
		p.Tokens = p.RateCapacity
		p.RefillAccum = 0
		p.Stats = PortStats{}
		// Subtree 是静态拓扑信息，重启不改变物理接线，保留
	}
	sw.FlowPorts = map[FlowID]map[PortID]*memberEntry{}
	sw.LMQ = map[FlowID]*lmqState{}
	sw.SourcePort = map[FlowID]PortID{}
	sw.SourceIP = map[FlowID]uint32{}
	sw.Conflicts = map[FlowID]*ConflictInfo{}
	sw.QuerierSeen = false
	sw.NoQTimer = 0
	sw.floodOpen = false
}
