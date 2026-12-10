package compat

import "testing"

func TestBuiltinMatrix(t *testing.T) {
	m := New()

	// NVIDIA: flash-attn native
	if lvl, _ := m.Level("nvidia", FeatFlashAttn); lvl != SupportNative {
		t.Errorf("nvidia flash-attn = %v, want native", lvl)
	}
	// Ascend: flash-attn is compat (CANN fused ops, not CUDA FA)
	if lvl, _ := m.Level("ascend", FeatFlashAttn); lvl != SupportCompat {
		t.Errorf("ascend flash-attn = %v, want compat", lvl)
	}
	// Ascend: W8A8 native (昇腾主推)
	if lvl, _ := m.Level("ascend", FeatW8A8); lvl != SupportNative {
		t.Errorf("ascend w8a8 = %v, want native", lvl)
	}
	// Hygon: FP8 not supported
	if lvl, _ := m.Level("hygon", FeatFP8); lvl != SupportNone {
		t.Errorf("hygon fp8 = %v, want none", lvl)
	}
	// Unknown vendor
	if lvl, _ := m.Level("qualcomm", FeatFlashAttn); lvl != SupportNone {
		t.Errorf("unknown vendor = %v, want none", lvl)
	}
}

func TestCheckRequest(t *testing.T) {
	m := New()

	// Ascend + w8a8 + paged-attn: all compatible
	if bad := m.CheckRequest("ascend", []string{"w8a8"}, []string{FeatPagedAttn}); len(bad) != 0 {
		t.Errorf("ascend w8a8+paged-attn should be compatible, got bad=%v", bad)
	}
	// Hygon + fp8: incompatible
	if bad := m.CheckRequest("hygon", []string{"fp8"}, nil); len(bad) != 1 || bad[0] != "fp8" {
		t.Errorf("hygon fp8 should be incompatible, got bad=%v", bad)
	}
	// Ascend + fp8: compat (not none), so compatible
	if bad := m.CheckRequest("ascend", []string{"fp8"}, nil); len(bad) != 0 {
		t.Errorf("ascend fp8 is compat not none, got bad=%v", bad)
	}
}

func TestRegisterOverride(t *testing.T) {
	m := New()
	m.Register(VendorProfile{
		Vendor:  "nvidia",
		Arch:    "custom",
		Entries: []Entry{{FeatFlashAttn, SupportNone, "test override"}},
	})
	if lvl, _ := m.Level("nvidia", FeatFlashAttn); lvl != SupportNone {
		t.Errorf("override failed: got %v", lvl)
	}
}
