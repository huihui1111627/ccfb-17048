package sim

import "testing"

// runSelfTest 以固定种子构建并跑完整仿真，返回违例数与报告，供各测试复用。
func runSelfTest(t *testing.T, seed uint64, access, stb, ticks int) *Report {
	t.Helper()
	topo := BuildTopology(TopologyConfig{
		AccessSwitches:    access,
		HostsPerAccess:    stb,
		HostsPerPort:      4,
		ChannelCount:      32,
		SSMShare:          0.2,
		MaxEntriesPerPort: 8,
	})
	e := NewEngine(topo, seed, ticks)
	e.Init()
	rep := e.Run()
	return rep
}

// TestDeterminism 同一种子多次运行必须得到完全一致的违例数与流量计数。
func TestDeterminism(t *testing.T) {
	const seed = uint64(42)
	var first int64 = -1
	for i := 0; i < 3; i++ {
		rep := runSelfTest(t, seed, 8, 120, 1500)
		if rep.Violations != 0 {
			t.Fatalf("run %d: %d violations", i, rep.Violations)
		}
		var actual int64
		// 重新取一次总量（报告里已有 TotalActual）
		actual = rep.TotalActual
		if first < 0 {
			first = actual
		} else if actual != first {
			t.Fatalf("non-deterministic traffic: %d vs %d", actual, first)
		}
	}
}

// TestInvariantSmall 小规模多种子：窗口外稳态不变量违例必须为 0。
func TestInvariantSmall(t *testing.T) {
	for _, seed := range []uint64{1, 42, 777} {
		rep := runSelfTest(t, seed, 4, 40, 800)
		if rep.Violations != 0 {
			t.Fatalf("seed %d: %d violations, sample=%+v", seed, rep.Violations, rep.ViolationSamples)
		}
		if rep.LatencySamples == 0 {
			t.Fatalf("seed %d: no latency samples collected", seed)
		}
		if rep.SavedPercent <= 0 {
			t.Fatalf("seed %d: snooping did not reduce traffic: %.2f%%", seed, rep.SavedPercent)
		}
	}
}

// TestInvariantLarge 几千台机顶盒规模的全事件自测。
func TestInvariantLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large-scale test in -short mode")
	}
	for _, seed := range []uint64{42, 2026} {
		rep := runSelfTest(t, seed, 16, 200, 3000)
		if rep.Violations != 0 {
			t.Fatalf("seed %d: %d window-external violations", seed, rep.Violations)
		}
		// 大型树上 snooping 相对全泛洪应有数量级的流量节省
		if rep.SavedPercent < 90 {
			t.Fatalf("seed %d: expected >90%% traffic saving, got %.2f%%", seed, rep.SavedPercent)
		}
	}
}

// TestSpoofAndMalformedDoNotCorruptState 伪造/畸形报文不得建立错误转发状态。
func TestSpoofAndMalformedDoNotCorruptState(t *testing.T) {
	rep := runSelfTest(t, 42, 4, 40, 800)
	if rep.AlertsByCode["spoof-dropped"] == 0 {
		t.Fatal("expected spoof-dropped alerts in adversarial scenario")
	}
	if rep.Violations != 0 {
		t.Fatalf("spoofed/malformed traffic corrupted forwarding state: %d violations", rep.Violations)
	}
}
