package allocator

import "testing"

const none = ^uint64(0) // "no volume" in expected sequences

func TestRRSkipsVolumes(t *testing.T) {
	cases := []struct {
		name   string
		volNum uint64
		skip   map[uint64]bool
		want   []uint64 // sequence of 6 calls
	}{
		{"nothing skipped", 3, nil, []uint64{0, 1, 2, 0, 1, 2}},
		{"one sealed", 3, map[uint64]bool{1: true}, []uint64{0, 2, 0, 2, 0, 2}},
		{"sealed first", 2, map[uint64]bool{0: true}, []uint64{1, 1, 1, 1, 1, 1}},
		{"all sealed", 2, map[uint64]bool{0: true, 1: true}, []uint64{none, none, none, none, none, none}},
		{"single volume", 1, nil, []uint64{0, 0, 0, 0, 0, 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := NewRR(tc.volNum)
			skip := func(k uint64) bool { return tc.skip[k] }
			for i, want := range tc.want {
				got, ok := a.Next(100, skip)
				if want == none {
					if ok {
						t.Fatalf("call %d: got %d, want no volume", i, got)
					}
					continue
				}
				if !ok || got != want {
					t.Fatalf("call %d: got %d ok=%v, want %d", i, got, ok, want)
				}
			}
		})
	}
}

// Unsealing restores the plain round robin without repeating the volume that was just chosen.
func TestRRUnseal(t *testing.T) {
	a := NewRR(3)
	sealed := map[uint64]bool{1: true}
	skip := func(k uint64) bool { return sealed[k] }
	got := []uint64{}
	for i := 0; i < 3; i++ {
		k, _ := a.Next(1, skip)
		got = append(got, k)
	}
	delete(sealed, 1)
	for i := 0; i < 3; i++ {
		k, _ := a.Next(1, skip)
		got = append(got, k)
	}
	want := []uint64{0, 2, 0, 1, 2, 0}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sequence %v, want %v", got, want)
		}
	}
}
