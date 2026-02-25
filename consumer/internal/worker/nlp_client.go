package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type NLPClient struct {
	url        string
	httpClient *http.Client
}

type extractRequest struct {
	DocumentPath string   `json:"document_path"`
	DataPoints   []string `json:"data_points"`
}

type extractResponse struct {
	ExtractedData map[string]string `json:"extracted_data"`
	Error         string            `json:"error,omitempty"`
}

func NewNLPClient(url string, timeout time.Duration) *NLPClient {
	return &NLPClient{
		url: strings.TrimRight(url, "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

func (c *NLPClient) Extract(
	ctx context.Context,
	documentPath string,
	dataPoints []string,
) (map[string]string, error) {
	requestPayload := extractRequest{
		DocumentPath: documentPath,
		DataPoints:   dataPoints,
	}

	body, err := json.Marshal(requestPayload)
	if err != nil {
		return nil, fmt.Errorf("marshal NLP request: %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create NLP request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")

	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("send NLP request: %w", err)
	}
	defer response.Body.Close()

	responseBytes, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read NLP response: %w", err)
	}

	if response.StatusCode >= 400 {
		return nil, fmt.Errorf("NLP service returned %d: %s", response.StatusCode, string(responseBytes))
	}

	var parsed extractResponse
	if err := json.Unmarshal(responseBytes, &parsed); err != nil {
		return nil, fmt.Errorf("decode NLP response: %w", err)
	}

	if parsed.Error != "" {
		return nil, fmt.Errorf("NLP extraction failed: %s", parsed.Error)
	}

	if parsed.ExtractedData == nil {
		parsed.ExtractedData = make(map[string]string)
	}
	return parsed.ExtractedData, nil
}
