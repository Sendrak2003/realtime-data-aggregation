package model

import "time"

// PageViewEvent represents a single page view event sent through Kafka.
type PageViewEvent struct {
	PageID       string    `json:"page_id"`
	UserID       string    `json:"user_id"`
	ViewDuration int       `json:"view_duration_ms"`
	Timestamp    time.Time `json:"timestamp"`
	UserAgent    string    `json:"user_agent,omitempty"`
	IPAddress    string    `json:"ip_address,omitempty"`
	Region       string    `json:"region,omitempty"`
	IsBounce     bool      `json:"is_bounce"`
}

// FailedMessage holds a message that could not be processed, destined for DLQ.
type FailedMessage struct {
	RawMessage  []byte
	ErrorReason string
	Offset      int64
	Partition   int32
	ErrorTime   time.Time
}
