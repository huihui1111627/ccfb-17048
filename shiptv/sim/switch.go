package sim

type PortKind int

const (
	PortUnused PortKind = iota
	PortAccess        // 下挂主机（机顶盒 / 源 / 询问者）
	PortUplink        // 上联口（朝核心）
	PortDownlink      // 下联口（朝更下层交换机）
)

func (k PortKind) String() string {
	switch k {
	case PortAccess:
		return "access"
	case PortUplink:
		return "uplink"
	case PortDownlink:
		return "downlink"
	}
	return "unused"
}

// memberEntry 是某个 (端口, 频道) 的订阅状态。
// 普通（任意源）订阅放 Wildcard；指定源（SSM）订阅按源 IP 分开记账。
// Aging 系列 map 记录每个主机各自的老化倒计时，支持逐主机超时。
type memberEntry struct {
	Wildcard     Bitset
	WildcardAge  map[int]int
	SSM          map[uint32]*Bitset
	SSMAge       map[uint32]map[int]int
}

func newMemberEntry(hostCap int) *memberEntry {
	return &memberEntry{
		Wildcard:    NewBitset(hostCap),
		WildcardAge: map[int]int{},
		SSM:         make(map[uint32]*Bitset),
		SSMAge:      make(map[uint32]map[int]int),
	}
}

// empty 判断表项是否已无任何订阅者。
func (m *memberEntry) empty() bool {
	if m.Wildcard.Count() > 0 {
		return false
	}
	for _, b := range m.SSM {
		if b.Count() > 0 {
			return false
		}
	}
	return true
}

// lmqState 是离开时的最后成员询问（last-member query）计时器。
type lmqState struct {
	Flow       FlowID
	Port       PortID // 发起离开的端口，超时后只删这个端口的表项
	Remaining  int    // 剩余 tick；归零时若仍无人报告则删表项
	Reported   bool
	SSM        bool
	SourceIP   uint32 // SSM 场景下询问的源
}

// Port 是交换机上的一个物理端口的全部 snooping 状态。
type Port struct {
	Kind PortKind

	// 直挂主机（仅 access 口非空）。
	Hosts     map[HostID]*Host
	Subtree   Bitset // 该端口下全网所有主机（用于伪造报文校验，拓扑静态预计算）

	Stats PortStats

	// 控制报文令牌桶限速（容量按端口下挂主机规模自适应，见 recomputeRateLimit）。
	Tokens        int
	RefillAccum   int
	RateCapacity  int
	RateRefill    int

	// 订阅表：flow -> memberEntry。Len 有上限，超限退回泛洪。
	Members map[FlowID]*memberEntry
	// Flooded 为 true 时该端口收到的所有组播数据按泛洪处理（表项上限兜底）。
	Flooded bool
	FloodAlerts int

	// mrouter 口学习：朝询问者/上联方向的端口及其老化计时。
	MRouterTimer int // >0 表示当前是 mrouter 口

	// 源学习：该端口学到过哪些频道源（flow -> 源 IP），用于双源/换源检测。
	LearnedSources map[FlowID]uint32
	SourceTimers   map[FlowID]int
	// LastDataTick 记录该端口每个流最近一次收到数据包的 tick，用于短窗口区分换源/双源。
	LastDataTick   map[FlowID]int
}

func newPort(hostCap int) *Port {
	return &Port{
		Hosts:          make(map[HostID]*Host),
		Subtree:        NewBitset(hostCap),
		Members:        make(map[FlowID]*memberEntry),
		LearnedSources: make(map[FlowID]uint32),
		SourceTimers:   make(map[FlowID]int),
		LastDataTick:   make(map[FlowID]int),
		RateCapacity:   RateBucketFloor,
		RateRefill:     RateRefillBase,
		Tokens:         RateBucketFloor,
	}
}

// recomputeRateLimit 在拓扑构建完成（Subtree 已知）后按端口下挂主机数标定令牌桶。
// 稳态合法速率 ≈ 主机数 / 查询周期（每个响应窗口每主机至多一个报告），
// 容量取该速率的 RateBurstMultiplier 倍并设地板值，确保只拦截超量攻击流量。
func (p *Port) recomputeRateLimit() {
	hosts := p.Subtree.Count()
	if hosts <= 0 {
		hosts = len(p.Hosts)
	}
	// 每个 RateRefillEvery 窗口允许的稳态报告数
	steady := RateRefillBase + hosts*RateRefillEvery/QueryInterval
	if steady < RateRefillBase {
		steady = RateRefillBase
	}
	p.RateRefill = steady
	cap := steady * RateBurstMultiplier
	if cap < RateBucketFloor {
		cap = RateBucketFloor
	}
	p.RateCapacity = cap
	if p.Tokens > cap || p.Tokens == 0 {
		p.Tokens = cap
	}
}

// Switch 是一台运行 IGMP snooping 的交换机（零配置，全部状态靠监听学到）。
type Switch struct {
	ID       SwitchID
	Name     string
	Ports    []*Port
	Uplink   PortID // 上联端口号；核心机为 -1
	ParentSW SwitchID
	ParentPT PortID

	// 频道状态
	FlowPorts map[FlowID]map[PortID]*memberEntry // flow -> 端口 -> 订阅
	LMQ       map[FlowID]*lmqState               // 进行中的最后成员询问
	// 源定位：flow -> 来源端口与源 IP
	SourcePort map[FlowID]PortID
	SourceIP   map[FlowID]uint32
	// 双源冲突：flow -> 冲突描述（当前源端口之外又出现一个源端口）
	Conflicts map[FlowID]*ConflictInfo

	// fail-open：长时间听不到任何询问者时进入组播泛洪模式
	QuerierSeen  bool
	NoQTimer     int
	floodOpen    bool

	// 重启
	DownUntil    int // >0 表示离线中，到该 tick 恢复
	RestartCount int

	// 表项上限（按端口计）
	MaxEntriesPerPort int

	HostCap int // 位图容量（全网主机数+1）
}

// ConflictInfo 描述同一频道出现多个源的情况，网页上明确标出。
type ConflictInfo struct {
	Flow        FlowID   `json:"flow"`
	ActivePort  PortID   `json:"activePort"`
	ActiveIP    uint32   `json:"activeIP"`
	OtherPort   PortID   `json:"otherPort"`
	OtherIP     uint32   `json:"otherIP"`
	StartedTick int      `json:"startedTick"`
	LastSeen    int      `json:"lastSeen"`
	Reason      string   `json:"reason"` // "duplicate-source"（同时双源）/ "source-switch"（换源）
}

// ConflictTimeout 是双源冲突中"另一端口"的存活判定：连续这么多 tick 没再收到
// 冲突源的数据，就认为它已停发，自动清除冲突并恢复主源转发（远短于源老化）。
const ConflictTimeout = QueryResponseInterval*2 + 2
