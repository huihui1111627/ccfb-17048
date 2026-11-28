package sim

import "sort"

// 本文件提供确定性的 map 遍历辅助。
// Go 的 map 迭代顺序是随机的，仿真要求同种子完全可复现，
// 因此凡是遍历结果会影响转发状态/事件顺序的 map，都先取有序 key 再遍历。

// sortedPortIDs 返回 map[PortID]V 的有序端口号。
func sortedPortIDs[V any](m map[PortID]V) []PortID {
	ids := make([]PortID, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// sortedFlowIDs 返回 map[FlowID]V 的有序频道号。
func sortedFlowIDs[V any](m map[FlowID]V) []FlowID {
	ids := make([]FlowID, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// sortedHostIDs 返回 map[int]V（主机老化表等）的有序主机号。
func sortedHostIDs[V any](m map[int]V) []int {
	ids := make([]int, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	sort.Ints(ids)
	return ids
}

// sortedHostIDKeys 返回 map[HostID]V（端口直挂主机表）的有序主机 ID。
func sortedHostIDKeys[V any](m map[HostID]V) []HostID {
	ids := make([]HostID, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// sortedUint32 返回 map[uint32]V（SSM 源表）的有序源 IP。
func sortedUint32[V any](m map[uint32]V) []uint32 {
	ids := make([]uint32, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
