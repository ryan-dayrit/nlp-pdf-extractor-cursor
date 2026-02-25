package worker

import "time"

const (
	EventDocumentUploaded    = "document.uploaded"
	EventExtractionCompleted = "extraction.completed"
)

type DocumentUploadedEvent struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	DocumentID  string    `json:"document_id"`
	FileName    string    `json:"file_name"`
	FilePath    string    `json:"file_path"`
	DataPoints  []string  `json:"data_points"`
	RequestedAt time.Time `json:"requested_at"`
}

type ExtractionCompletedEvent struct {
	EventID       string            `json:"event_id"`
	EventType     string            `json:"event_type"`
	DocumentID    string            `json:"document_id"`
	ExtractedData map[string]string `json:"extracted_data"`
	Error         string            `json:"error,omitempty"`
	CompletedAt   time.Time         `json:"completed_at"`
}
