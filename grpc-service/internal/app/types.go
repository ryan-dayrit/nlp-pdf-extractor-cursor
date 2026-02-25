package app

import "time"

type DocumentStatus string

const (
	StatusPending   DocumentStatus = "PENDING"
	StatusCompleted DocumentStatus = "COMPLETED"
	StatusFailed    DocumentStatus = "FAILED"
)

type DocumentRecord struct {
	ID          string            `json:"document_id"`
	FileName    string            `json:"file_name"`
	FilePath    string            `json:"file_path"`
	DataPoints  []string          `json:"data_points"`
	Extracted   map[string]string `json:"extracted_data"`
	Status      DocumentStatus    `json:"status"`
	Error       string            `json:"error,omitempty"`
	RequestedAt time.Time         `json:"requested_at"`
	CompletedAt *time.Time        `json:"completed_at,omitempty"`
}

func (r DocumentRecord) Clone() DocumentRecord {
	out := r
	out.DataPoints = append([]string(nil), r.DataPoints...)
	if r.Extracted != nil {
		out.Extracted = make(map[string]string, len(r.Extracted))
		for k, v := range r.Extracted {
			out.Extracted[k] = v
		}
	}
	return out
}
