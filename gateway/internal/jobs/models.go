package jobs

import (
	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/metrics"
)

// Model is a public model ID: what a customer asks for and is charged for. Which speech model does
// the work is the worker's configuration, and is recorded on each finished job.
type Model struct {
	ID             string
	Endpoint       string
	Task           string
	SourceLanguage string
	TargetLanguage string
	PerHourMicro   int64
}

var Models = []Model{
	{ID: "langgenie-od-od-v1", Endpoint: "/v1/speech-to-text", Task: "transcribe",
		SourceLanguage: "od-IN", TargetLanguage: "od-IN", PerHourMicro: 30 * credits.Rupee},
	{ID: "langgenie-od-en-v1", Endpoint: "/v1/speech-translate", Task: "translate",
		SourceLanguage: "od-IN", TargetLanguage: "en-IN", PerHourMicro: 45 * credits.Rupee},
}

func init() {
	for _, m := range Models { // so that a graph shows zero, not nothing, before the first job
		metrics.AudioSeconds.WithLabelValues(m.ID)
		metrics.ChargedRupees.WithLabelValues(m.ID)
	}
}

func FindModel(id string) (Model, bool) {
	for _, m := range Models {
		if m.ID == id {
			return m, true
		}
	}
	return Model{}, false
}

func ModelForEndpoint(endpoint string) Model {
	for _, m := range Models {
		if m.Endpoint == endpoint {
			return m
		}
	}
	panic("no model for " + endpoint)
}
