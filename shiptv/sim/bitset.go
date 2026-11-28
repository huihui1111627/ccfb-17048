package sim

// Bitset 是主机/流集合，仿真规模（几千台主机、几十个频道）下用 uint64 位图足够。
type Bitset struct {
	bits []uint64
}

func NewBitset(capacity int) Bitset {
	return Bitset{bits: make([]uint64, (capacity+63)/64)}
}

func (s *Bitset) Set(id int) {
	s.bits[id>>6] |= 1 << uint(id&63)
}

func (s *Bitset) Clear(id int) {
	s.bits[id>>6] &^= 1 << uint(id&63)
}

func (s *Bitset) Has(id int) bool {
	return s.bits[id>>6]&(1<<uint(id&63)) != 0
}

func (s *Bitset) ClearAll() {
	for i := range s.bits {
		s.bits[i] =0
	}
}

// Add 把 s 置为 s ∪ other。
func (s *Bitset) Add(other *Bitset) {
	for i := range s.bits {
		s.bits[i] |= other.bits[i]
	}
}

// ContainsAny 判断 s 与 other 是否有交集。
func (s *Bitset) ContainsAny(other *Bitset) bool {
	for i := range s.bits {
		if s.bits[i]&other.bits[i] != 0 {
			return true
		}
	}
	return false
}

// Equals 判断两个集合是否相同（容量按 s 自身）。
func (s *Bitset) Equals(other *Bitset) bool {
	for i := range s.bits {
		if s.bits[i] != other.bits[i] {
			return false
		}
	}
	return true
}

// Count 返回集合元素个数。
func (s *Bitset) Count() int {
	n := 0
	for _, w := range s.bits {
		n += popcount(w)
	}
	return n
}

func popcount(x uint64) int {
	// 标准库 bits.OnesCount64 也行，这里保持零依赖风格。
	x = x - (x>>1)&0x5555555555555555
	x = (x & 0x3333333333333333) + ((x >> 2) & 0x3333333333333333)
	x = (x + (x >> 4)) & 0x0f0f0f0f0f0f0f0f
	return int((x * 0x0101010101010101) >> 56)
}

// Members 按升序返回集合内所有元素。
func (s *Bitset) Members() []int {
	out := make([]int, 0, s.Count())
	for i, w := range s.bits {
		base := i << 6
		for w != 0 {
			b := base + trailingZeros(w)
			out = append(out, b)
			w &= w - 1
		}
	}
	return out
}

func trailingZeros(x uint64) int {
	// 借用 popcount 技巧：x&-x 后查表不划算，直接用循环；位图位数很少。
	n := 0
	for x&1 == 0 {
		x >>= 1
		n++
	}
	return n
}
