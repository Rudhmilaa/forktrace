package simulate

import "testing"

func TestFailDraws(t *testing.T) {
	want42 := []bool{true, true, false, false, true, true, true, true}
	for i, want := range want42 {
		if got := Fail(42, i+1); got != want {
			t.Fatalf("seed 42 attempt %d = %v, want %v", i+1, got, want)
		}
	}
	if !Fail(7, 1) || Fail(7, 2) {
		t.Fatal("seed 7 draws fail, success")
	}
}
