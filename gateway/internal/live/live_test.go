package live

import "testing"

func ready(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestHub(t *testing.T) {
	h := NewHub()
	a, stopA := h.Subscribe("a")
	b, stopB := h.Subscribe("b")

	h.dispatch("a:1")
	h.dispatch("a:2") // the second finds the first still waiting
	h.dispatch("nonsense")
	if !ready(a) || ready(a) || ready(b) {
		t.Error("want one wake-up, for a only")
	}
	h.resync()
	if !ready(a) || !ready(b) {
		t.Error("a resync wakes everyone")
	}
	stopA()
	h.dispatch("a:3")
	if ready(a) {
		t.Error("woken after unsubscribing")
	}
	stopB()
	if len(h.subs) != 0 {
		t.Errorf("left behind: %v", h.subs)
	}
}
