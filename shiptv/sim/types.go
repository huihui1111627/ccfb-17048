package sim

// 仿真时间单位：1 tick = 100ms（IGMP 定时器按 tick 取整，与真实协议同量级）。
const TickMS = 100

// IGMP 定时器（tick）。数字沿用 IGMPv2/v3 常用默认值，按 100ms/tick 缩放。
const (
	QueryInterval              = 125 // QI：通用查询周期 ~12.5s
	QueryResponseInterval      = 10  // QRI：查询最大响应时间 ~1s
	LastMemberQueryInterval    = 1   // LMQI
	LastMemberQueryCount       = 3   // LMQC
	GroupMembershipInterval    = QueryInterval*2 + QueryResponseInterval // 260：组成员老化
	LastMemberQueryTime        = LastMemberQueryInterval * LastMemberQueryCount
	MrouterPortLifetime        = QueryInterval*2 + QueryResponseInterval // 260：上联 mrouter 口老化
	OtherQuerierPresentTime    = QueryInterval*2 + QueryResponseInterval/2
	StartupQueryInterval       = 3
	StartupQueryCount          = 2
	SourceLifetime             = GroupMembershipInterval // 源端口学习表项老化
	// SourceActiveWindow 是判定"原源端口当前是否仍在来流"的短窗口：
	// 超过这么多 tick 没收到原源数据，新端口来流即视为换源而非双源冲突。
	SourceActiveWindow         = QueryResponseInterval*2 + 2
	NoQuerierFloodAfter        = OtherQuerierPresentTime // 询问者消失后 fail-open 泛洪
)

// 控制报文限速：每个端口一个令牌桶，防止畸形/伪造报文把交换机拖垮。
// 容量按端口下挂主机规模自适应（见 Port.tokensFor），保证合法协议峰值
// （每个查询响应窗口内每台主机至多一个报告）能完整通过，只拦截超量洪泛。
const (
	RateBucketFloor     = 64
	RateRefillEvery     = 10 // tick
	RateRefillBase      = 32
	RateBurstMultiplier = 4  // 允许突发到稳态速率的 4 倍
)

// 交换机重启下线时长。
const SwitchRebootTicks = 10

// PacketKind 是链路上传递的报文类型。
type PacketKind int

const (
	PktData PacketKind = iota // 组播数据（电视频道流）
	PktGeneralQuery           // IGMP 通用查询
	PktGroupQuery             // IGMP 指定组查询
	PktReport                 // IGMP 成员报告（加入）
	PktLeave                  // IGMP 离开
)

func (k PacketKind) String() string {
	switch k {
	case PktData:
		return "data"
	case PktGeneralQuery:
		return "general-query"
	case PktGroupQuery:
		return "group-query"
	case PktReport:
		return "report"
	case PktLeave:
		return "leave"
	}
	return "unknown"
}

// SwitchID / PortID / HostID / FlowID 是全网稳定标识。
type SwitchID int
type PortID int
type HostID int
type FlowID int

// Endpoint 是交换机上的一个物理端口。
type Endpoint struct {
	Switch SwitchID
	Port   PortID
}

// Packet 是一条经过交换机的报文（控制报文或数据报文）。
type Packet struct {
	Kind      PacketKind
	Src       HostID  // 发送者标识（机顶盒 / 频道源 / 询问者）
	SrcIP     uint32  // 发送者 IP（伪造报文可冒用）
	Group     uint32  // 组播组地址；通用查询为 0
	Flow      FlowID  // 关联频道流；通用查询为 -1
	SSM       bool    // 报告是否为指定源（SSM）订阅
	SrcIPFilter uint32 // SSM 订阅指定的源 IP
	Malformed bool    // 格式错误标记：交换机会直接丢弃且不建任何状态

	// 链路层投递信息
	IngressSW   SwitchID
	IngressPort PortID
}

// Alert 是交换机上报告警事件，网页上按时间线展示。
type Alert struct {
	Tick     int      `json:"tick"`
	Severity string   `json:"severity"` // warn / crit
	Code     string   `json:"code"`
	Switch   SwitchID `json:"switch"`
	Port     PortID   `json:"port"`
	Flow     FlowID   `json:"flow"`
	Message  string   `json:"message"`
}

// PortStats 是单个端口的累计计数。
type PortStats struct {
	DataIn            int64 `json:"dataIn"`
	DataOut           int64 `json:"dataOut"`
	CtrlIn            int64 `json:"ctrlIn"`
	CtrlDropped       int64 `json:"ctrlDropped"` // 限速丢弃
	MalformedDropped  int64 `json:"malformedDropped"`
	SpoofDropped      int64 `json:"spoofDropped"` // 伪造（端口下无此主机）丢弃
	FloodDataOut      int64 `json:"floodDataOut"` // 兜底泛洪发出的数据包
}

// TickStat 是每个 tick 的全网流量统计。
type TickStat struct {
	Tick               int   `json:"tick"`
	ActualReplications int64 `json:"actualReplications"` // 实际组播复制份数（逐链路）
	FloodReplications  int64 `json:"floodReplications"`  // 若全网泛洪会产生的复制份数
	DataPackets        int64 `json:"dataPackets"`
	CtrlPackets        int64 `json:"ctrlPackets"`
	Violations         int   `json:"violations"`
}
