package sim

type HostKind int

const (
	HostSTB HostKind = iota
	HostSource
	HostQuerier
)

// Host 是一台终端：机顶盒、频道源或 IGMP 询问者。
type Host struct {
	ID     HostID
	Kind   HostKind
	Name   string
	IP     uint32
	Attach Endpoint

	Powered bool // 开机/关机（STB、源、询问者通用；询问者"挂掉"用 Powered=false）
	CableUp bool // 网线是否插着（拔线事件）

	// ---- 机顶盒状态 ----
	Current  FlowID // 当前观看的频道，-1 表示没看
	UseSSM   bool   // 加入时是否带源过滤（IGMPv3 SSM 风格）
	// Pending 记录"已发加入、尚未收到第一个数据包"的频道，用于换台延迟统计。
	Pending map[FlowID]int // flow -> 发起加入的 tick
	// PendingStart 单独保留发起 tick，解析延迟时 Pending 可能已被重传逻辑删除。
	PendingStart map[FlowID]int
	// QueryDue：通用查询后本机应发报告的 tick；-1 表示无待响应。
	QueryDue int
	// GSQFlow / GSQDue：指定组查询的待响应。
	GSQFlow FlowID
	GSQDue  int
	lastQueryTick int
	retryCount    map[FlowID]int

	// ---- 频道源状态 ----
	Sending map[FlowID]bool

	// ---- 询问者状态 ----
	StartupSent int
	IsActive    bool // 当前是否为有效询问者（选举结果）
}

// Online 表示主机当前可收发报文（开机且网线正常）。
func (h *Host) Online() bool {
	return h.Powered && h.CableUp
}
