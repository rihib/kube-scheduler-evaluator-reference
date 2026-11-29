package fgd

import (
	"strconv"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func containersWithCPU(milliCPU int64) []v1.Container {
	return []v1.Container{
		{
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceCPU: *resource.NewMilliQuantity(milliCPU, resource.DecimalSI),
				},
			},
		},
	}
}

// alibabacloud.com/gpu-milli は 1〜1000 でなければならない（Request.MilliGPU の
// 不変条件）。0 や 1000 を超える値は、annotation を読む境界でエラーにする。
func TestRequestFromAnnotations_RejectsMilliGPUOutOfRange(t *testing.T) {
	for _, milli := range []string{"0", "1001", "-1"} {
		t.Run(milli, func(t *testing.T) {
			_, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
				MilliAnnotationKey: milli,
			})
			if err == nil {
				t.Errorf("RequestFromAnnotations(gpu-milli=%q) = nil error, want an error (MilliGPU must be 1-1000)", milli)
			}
		})
	}
}

// 1〜1000 の範囲内なら、そのまま Request.MilliGPU になる。
func TestRequestFromAnnotations_AcceptsMilliGPUInRange(t *testing.T) {
	for _, milli := range []int64{1, 500, 1000} {
		req, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
			MilliAnnotationKey: strconv.FormatInt(milli, 10),
		})
		if err != nil {
			t.Fatalf("RequestFromAnnotations(gpu-milli=%d) error = %v, want nil", milli, err)
		}
		if req.MilliGPU != milli || req.GPUCount != 1 {
			t.Errorf("RequestFromAnnotations(gpu-milli=%d) = %+v, want MilliGPU=%d GPUCount=1", milli, req, milli)
		}
	}
}

// -1 の "gpu-milli" のケースは ParseInt 自体は通るが、範囲検査（1〜1000）で
// 弾かれる。範囲外の値が ParseInt のエラーと混同されないことを確かめる。
func TestRequestFromAnnotations_RejectsMalformedMilliGPU(t *testing.T) {
	_, err := RequestFromAnnotations(containersWithCPU(1000), map[string]string{
		MilliAnnotationKey: "not-a-number",
	})
	if err == nil {
		t.Errorf("RequestFromAnnotations(gpu-milli=%q) = nil error, want an error", "not-a-number")
	}
}
