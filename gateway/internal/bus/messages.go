package bus

import "encoding/json"

const Version = 1

// Job asks a worker to process one file.
type Job struct {
	Version        int    `json:"version"`
	JobID          string `json:"job_id"`
	Attempt        int    `json:"attempt"`
	Task           string `json:"task"`
	WithTimestamps bool   `json:"with_timestamps"`
	AudioURL       string `json:"audio_url"`
}

// Event is something a worker reports about a job. Key is unique within the job.
type Event struct {
	Version int             `json:"version"`
	JobID   string          `json:"job_id"`
	Key     string          `json:"key"`
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}
