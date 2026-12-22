package render

import "time"

// Pressure is an aggregate snapshot of render admission activity and outcomes.
// Durations are cumulative; the snapshot contains no route or request data.
type Pressure struct {
	Active           int           `json:"active"`
	Waiting          int           `json:"waiting"`
	Admitted         uint64        `json:"admitted"`
	Rejected         uint64        `json:"rejected"`
	Fallbacks        uint64        `json:"fallbacks"`
	TotalWait        time.Duration `json:"total_wait"`
	LoaderSamples    uint64        `json:"loader_samples"`
	TotalLoader      time.Duration `json:"total_loader"`
	FirstByteSamples uint64        `json:"first_byte_samples"`
	TotalFirstByte   time.Duration `json:"total_first_byte"`
}
