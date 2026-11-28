package sim

// RNG 是固定种子的确定性伪随机源（xorshift64*），保证同一种子跑出完全一致的事件序列。
type RNG struct {
	state uint64
}

func NewRNG(seed uint64) *RNG {
	if seed == 0 {
		seed = 0x9e3779b97f4a7c15
	}
	return &RNG{state: seed}
}

func (r *RNG) Uint64() uint64 {
	x := r.state
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	r.state = x
	return x * 0x2545F4914F6CDD1D
}

// Intn 返回 [0,n) 的均匀整数。
func (r *RNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.Uint64() % uint64(n))
}

// Float 返回 [0,1) 的浮点。
func (r *RNG) Float() float64 {
	return float64(r.Uint64()>>11) / float64(1<<53)
}

// Chance 以概率 p 返回 true。
func (r *RNG) Chance(p float64) bool {
	return r.Float() < p
}

// Pick 从切片中均匀挑一个下标。
func Pick[T any](r *RNG, xs []T) int {
	return r.Intn(len(xs))
}
