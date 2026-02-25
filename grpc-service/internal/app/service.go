package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	extractorv1 "github.com/example/nlp-pdf-extractor/grpc-service/gen/extractor/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Service struct {
	extractorv1.UnimplementedExtractionServiceServer
	store      *Store
	producer   *KafkaProducer
	storageDir string
}

func NewService(store *Store, producer *KafkaProducer, storageDir string) *Service {
	return &Service{
		store:      store,
		producer:   producer,
		storageDir: storageDir,
	}
}

func (s *Service) SubmitDocument(
	ctx context.Context,
	req *extractorv1.SubmitDocumentRequest,
) (*extractorv1.SubmitDocumentResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	record, err := s.SubmitDocumentInternal(ctx, req.GetFileName(), req.GetPdfBytes(), req.GetDataPoints())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to submit document: %v", err)
	}

	return &extractorv1.SubmitDocumentResponse{
		DocumentId: record.ID,
		Status:     string(record.Status),
	}, nil
}

func (s *Service) SubmitDocumentInternal(
	ctx context.Context,
	fileName string,
	pdfBytes []byte,
	dataPoints []string,
) (DocumentRecord, error) {
	if len(pdfBytes) == 0 {
		return DocumentRecord{}, errors.New("pdf bytes are required")
	}
	if strings.TrimSpace(fileName) == "" {
		fileName = "upload.pdf"
	}

	cleanDataPoints := sanitizeDataPoints(dataPoints)
	if len(cleanDataPoints) == 0 {
		return DocumentRecord{}, errors.New("at least one data point is required")
	}

	documentID := uuid.NewString()
	documentPath := filepath.Join(s.storageDir, documentID+".pdf")
	record := s.store.Create(documentID, fileName, documentPath, cleanDataPoints)

	if err := os.WriteFile(documentPath, pdfBytes, 0o600); err != nil {
		s.store.MarkFailed(documentID, "unable to persist uploaded PDF", time.Now().UTC())
		return DocumentRecord{}, fmt.Errorf("write PDF to disk: %w", err)
	}

	event := DocumentUploadedEvent{
		EventID:     uuid.NewString(),
		EventType:   EventDocumentUploaded,
		DocumentID:  documentID,
		FileName:    fileName,
		FilePath:    documentPath,
		DataPoints:  cleanDataPoints,
		RequestedAt: record.RequestedAt,
	}

	if err := s.producer.PublishDocumentUploaded(ctx, event); err != nil {
		s.store.MarkFailed(documentID, "failed to publish Kafka event", time.Now().UTC())
		return DocumentRecord{}, fmt.Errorf("publish upload event: %w", err)
	}

	latest, _ := s.store.Get(documentID)
	return latest, nil
}

func (s *Service) GetDocumentResult(
	_ context.Context,
	req *extractorv1.GetDocumentResultRequest,
) (*extractorv1.GetDocumentResultResponse, error) {
	if req == nil || strings.TrimSpace(req.GetDocumentId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "document_id is required")
	}

	record, ok := s.store.Get(req.GetDocumentId())
	if !ok {
		return nil, status.Error(codes.NotFound, "document not found")
	}

	result := &extractorv1.GetDocumentResultResponse{
		DocumentId:    record.ID,
		Status:        string(record.Status),
		DataPoints:    append([]string(nil), record.DataPoints...),
		Error:         record.Error,
		RequestedAt:   record.RequestedAt.Format(time.RFC3339),
		ExtractedData: make(map[string]string, len(record.Extracted)),
	}
	for k, v := range record.Extracted {
		result.ExtractedData[k] = v
	}
	if record.CompletedAt != nil {
		result.CompletedAt = record.CompletedAt.Format(time.RFC3339)
	}

	return result, nil
}

func sanitizeDataPoints(dataPoints []string) []string {
	out := make([]string, 0, len(dataPoints))
	seen := make(map[string]struct{})
	for _, point := range dataPoints {
		clean := strings.TrimSpace(point)
		if clean == "" {
			continue
		}
		if _, ok := seen[clean]; ok {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	return out
}
