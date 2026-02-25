package app

import (
	"sync"
	"time"
)

type Store struct {
	mu   sync.RWMutex
	docs map[string]*DocumentRecord
}

func NewStore() *Store {
	return &Store{
		docs: make(map[string]*DocumentRecord),
	}
}

func (s *Store) Create(id, fileName, filePath string, dataPoints []string) DocumentRecord {
	s.mu.Lock()
	defer s.mu.Unlock()

	record := &DocumentRecord{
		ID:          id,
		FileName:    fileName,
		FilePath:    filePath,
		DataPoints:  append([]string(nil), dataPoints...),
		Extracted:   make(map[string]string),
		Status:      StatusPending,
		RequestedAt: time.Now().UTC(),
	}
	s.docs[record.ID] = record
	return record.Clone()
}

func (s *Store) SetFilePath(id, filePath string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.docs[id]
	if !ok {
		return false
	}
	record.FilePath = filePath
	return true
}

func (s *Store) Get(id string) (DocumentRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	record, ok := s.docs[id]
	if !ok {
		return DocumentRecord{}, false
	}
	return record.Clone(), true
}

func (s *Store) MarkCompleted(id string, extracted map[string]string, completedAt time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.docs[id]
	if !ok {
		return false
	}
	record.Extracted = make(map[string]string, len(extracted))
	for k, v := range extracted {
		record.Extracted[k] = v
	}
	record.Status = StatusCompleted
	record.Error = ""
	ts := completedAt.UTC()
	record.CompletedAt = &ts
	return true
}

func (s *Store) MarkFailed(id, errMessage string, completedAt time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.docs[id]
	if !ok {
		return false
	}
	record.Status = StatusFailed
	record.Error = errMessage
	ts := completedAt.UTC()
	record.CompletedAt = &ts
	return true
}
