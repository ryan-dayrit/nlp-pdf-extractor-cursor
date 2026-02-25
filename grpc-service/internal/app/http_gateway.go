package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

func NewHTTPHandler(service *Service, store *Store) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/api/documents", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			http.Error(w, "invalid multipart form", http.StatusBadRequest)
			return
		}

		file, fileHeader, err := r.FormFile("file")
		if err != nil {
			http.Error(w, "file field is required", http.StatusBadRequest)
			return
		}
		defer file.Close()

		pdfBytes, err := io.ReadAll(file)
		if err != nil {
			http.Error(w, "unable to read uploaded file", http.StatusBadRequest)
			return
		}

		dataPoints, err := parseDataPoints(r.FormValue("data_points"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		record, err := service.SubmitDocumentInternal(r.Context(), fileHeader.Filename, pdfBytes, dataPoints)
		if err != nil {
			http.Error(w, fmt.Sprintf("submission failed: %v", err), http.StatusInternalServerError)
			return
		}

		writeJSON(w, http.StatusAccepted, map[string]string{
			"document_id": record.ID,
			"status":      string(record.Status),
		})
	})

	mux.HandleFunc("/api/documents/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		documentID := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/api/documents/"))
		if documentID == "" {
			http.Error(w, "document id is required", http.StatusBadRequest)
			return
		}

		record, ok := store.Get(documentID)
		if !ok {
			http.Error(w, "document not found", http.StatusNotFound)
			return
		}

		response := map[string]any{
			"document_id":    record.ID,
			"status":         record.Status,
			"data_points":    record.DataPoints,
			"extracted_data": record.Extracted,
			"error":          record.Error,
			"requested_at":   record.RequestedAt.Format(time.RFC3339),
		}
		if record.CompletedAt != nil {
			response["completed_at"] = record.CompletedAt.Format(time.RFC3339)
		}

		writeJSON(w, http.StatusOK, response)
	})

	return withCORS(mux)
}

func parseDataPoints(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("data_points is required (JSON array or comma-separated string)")
	}

	// JSON array form is easier for frontend submissions.
	if strings.HasPrefix(raw, "[") {
		var points []string
		if err := json.Unmarshal([]byte(raw), &points); err != nil {
			return nil, errors.New("data_points JSON must be an array of strings")
		}
		points = sanitizeDataPoints(points)
		if len(points) == 0 {
			return nil, errors.New("at least one non-empty data point is required")
		}
		return points, nil
	}

	points := sanitizeDataPoints(strings.Split(raw, ","))
	if len(points) == 0 {
		return nil, errors.New("at least one non-empty data point is required")
	}
	return points, nil
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
