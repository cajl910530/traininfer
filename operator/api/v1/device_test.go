package v1

import (
	"strings"
	"testing"
)

// TestDeviceSliceValidation 覆盖合法/非法切分规格。
func TestDeviceSliceValidation(t *testing.T) {
	valid := []DeviceSlice{
		{Mode: "whole", ComputeFraction: 1.0, MemoryFraction: 1.0, ResourceName: "nvidia.com/gpu", Quantity: 1},
		{Mode: "mig", Spec: "7g.80gb", ComputeFraction: 0.5, MemoryFraction: 0.5, ResourceName: "nvidia.com/mig-7g.80gb", Quantity: 1},
		{Mode: "vgpu", Spec: "1g.5gb", ComputeFraction: 0.2, MemoryFraction: 0.1, ResourceName: "nvidia.com/vgpu-1g.5gb", Quantity: 2},
		{Mode: "mps", ComputeFraction: 0.33, MemoryFraction: 0.4, ResourceName: "nvidia.com/gpu", Quantity: 1},
		{Mode: "vnpu", ComputeFraction: 1.0, MemoryFraction: 0.5, ResourceName: "cambricon.com/vnpu", Quantity: 1},
		{Mode: "vmlu", ComputeFraction: 0.5, MemoryFraction: 0.5, ResourceName: "cambricon.com/vmlu", Quantity: 1},
	}
	for _, s := range valid {
		if err := s.Validate(); err != nil {
			t.Errorf("valid slice %v rejected: %v", s, err)
		}
	}

	invalid := []struct {
		slice  DeviceSlice
		substr string
	}{
		{DeviceSlice{Mode: "bogus", ComputeFraction: 1, MemoryFraction: 1, ResourceName: "nvidia.com/gpu", Quantity: 1}, "mode"},
		{DeviceSlice{Mode: "whole", ComputeFraction: 0.5, MemoryFraction: 1.0, ResourceName: "nvidia.com/gpu", Quantity: 1}, "whole slice"},
		{DeviceSlice{Mode: "whole", ComputeFraction: 1.0, MemoryFraction: 0.5, ResourceName: "nvidia.com/gpu", Quantity: 1}, "whole slice"},
		{DeviceSlice{Mode: "mig", ComputeFraction: 0, MemoryFraction: 0.5, ResourceName: "nvidia.com/gpu", Quantity: 1}, "computeFraction"},
		{DeviceSlice{Mode: "mig", ComputeFraction: 1.1, MemoryFraction: 0.5, ResourceName: "nvidia.com/gpu", Quantity: 1}, "computeFraction"},
		{DeviceSlice{Mode: "mig", ComputeFraction: 0.5, MemoryFraction: 0, ResourceName: "nvidia.com/gpu", Quantity: 1}, "memoryFraction"},
		{DeviceSlice{Mode: "mig", ComputeFraction: 0.5, MemoryFraction: 0.5, ResourceName: "", Quantity: 1}, "resourceName"},
		{DeviceSlice{Mode: "mig", ComputeFraction: 0.5, MemoryFraction: 0.5, ResourceName: "nvidia.com/gpu", Quantity: 0}, "quantity"},
	}
	for _, tc := range invalid {
		err := tc.slice.Validate()
		if err == nil {
			t.Errorf("invalid slice %+v accepted", tc.slice)
			continue
		}
		if !strings.Contains(err.Error(), tc.substr) {
			t.Errorf("invalid slice %+v: expected error containing %q, got %v", tc.slice, tc.substr, err)
		}
	}
}

// TestSharingModeDefaults 验证潮汐策略默认 exclusive。
func TestSharingModeDefaults(t *testing.T) {
	sp := &TidalPolicySpec{
		InferenceServiceRef: "svc",
		SilverQueueRef:      "silver-queue",
		MinReadyReplicas:    1,
	}
	d := sp.Defaults()
	if d.SharingMode != SharingModeExclusive {
		t.Fatalf("expected default sharingMode %q, got %q", SharingModeExclusive, d.SharingMode)
	}
	// 显式 shared 不被默认逻辑覆盖。
	sp.SharingMode = SharingModeShared
	d = sp.Defaults()
	if d.SharingMode != SharingModeShared {
		t.Fatalf("explicit shared sharingMode must be preserved, got %q", d.SharingMode)
	}
	// 空值补齐后，未提供 slicePolicy 的 shared 策略应被拒绝。
	p := &TidalPolicy{Metadata: ObjectMeta{Name: "tp"}, Spec: *sp}
	if err := p.Validate(); err == nil || !strings.Contains(err.Error(), "slicePolicy") {
		t.Fatalf("shared without slicePolicy must be rejected, got %v", err)
	}
	// 默认 exclusive 且无 slicePolicy 应通过。
	sp.SharingMode = ""
	d = sp.Defaults()
	p = &TidalPolicy{Metadata: ObjectMeta{Name: "tp"}, Spec: *d}
	if err := p.Validate(); err != nil {
		t.Fatalf("default exclusive policy rejected: %v", err)
	}
}

// TestSlicePolicyValidation 验证比例约束（各占比落在 [0,1]，且推理+训练最小占比之和 ≤ 1.0）。
func TestSlicePolicyValidation(t *testing.T) {
	valid := []SlicePolicy{
		{MinInferenceFraction: 0.3, MinTrainingFraction: 0.4, StepFraction: 0.1, TopologyAware: true},
		{MinInferenceFraction: 0.5, MinTrainingFraction: 0.5, StepFraction: 0.1},
		{MinInferenceFraction: 0.0, MinTrainingFraction: 0.0, StepFraction: 0.05},
	}
	for _, p := range valid {
		if err := p.Validate(); err != nil {
			t.Errorf("valid slice policy %+v rejected: %v", p, err)
		}
	}

	invalid := []struct {
		policy SlicePolicy
		substr string
	}{
		{SlicePolicy{MinInferenceFraction: 0.6, MinTrainingFraction: 0.5, StepFraction: 0.1}, "<= 1.0"},
		{SlicePolicy{MinInferenceFraction: -0.1, MinTrainingFraction: 0.1, StepFraction: 0.1}, "minInferenceFraction"},
		{SlicePolicy{MinInferenceFraction: 0.1, MinTrainingFraction: 1.1, StepFraction: 0.1}, "minTrainingFraction"},
		{SlicePolicy{MinInferenceFraction: 0.3, MinTrainingFraction: 0.4, StepFraction: -0.1}, "stepFraction"},
	}
	for _, tc := range invalid {
		err := tc.policy.Validate()
		if err == nil {
			t.Errorf("invalid slice policy %+v accepted", tc.policy)
			continue
		}
		if !strings.Contains(err.Error(), tc.substr) {
			t.Errorf("invalid slice policy %+v: expected error containing %q, got %v", tc.policy, tc.substr, err)
		}
	}
}

// TestDeviceProfileValidation 覆盖设备能力描述的合法/非法输入。
func TestDeviceProfileValidation(t *testing.T) {
	valid := &DeviceProfile{Vendor: "nvidia", Model: "A100-80GB", TotalMemoryGB: 80, Interconnect: "nvlink", MIGCapable: true, VGpuCapable: true}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid profile rejected: %v", err)
	}
	for _, bad := range []*DeviceProfile{
		{Vendor: "", Model: "A100", TotalMemoryGB: 80},
		{Vendor: "nvidia", Model: "", TotalMemoryGB: 80},
		{Vendor: "nvidia", Model: "A100", TotalMemoryGB: 0},
	} {
		if err := bad.Validate(); err == nil {
			t.Errorf("invalid profile %+v accepted", bad)
		}
	}
}

// TestJobSlicesValidation 验证作业切分规格的准入（整卡默认与 MIG 切分）。
func TestJobSlicesValidation(t *testing.T) {
	j := validRLJob()
	j.Spec.Slices = []DeviceSlice{
		{Mode: "mig", Spec: "7g.80gb", ComputeFraction: 0.5, MemoryFraction: 0.5, ResourceName: "nvidia.com/mig-7g.80gb", Quantity: 1},
	}
	if err := j.Validate(); err != nil {
		t.Fatalf("job with valid slices rejected: %v", err)
	}
	// 非法切分被拒绝。
	j.Spec.Slices = []DeviceSlice{{Mode: "mig", ComputeFraction: 0, MemoryFraction: 0.5, ResourceName: "nvidia.com/gpu", Quantity: 1}}
	if err := j.Validate(); err == nil || !strings.Contains(err.Error(), "spec.slices") {
		t.Fatalf("job with invalid slices must be rejected, got %v", err)
	}
}
