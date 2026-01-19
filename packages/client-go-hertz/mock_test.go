package durablestreams

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
)

// mockServer provides a configurable mock HTTP server for testing.
type mockServer struct {
	*httptest.Server
	mu       sync.Mutex
	handlers map[string]http.HandlerFunc

	// Track requests for assertions
	requests []mockRequest
}

type mockRequest struct {
	Method  string
	Path    string
	Headers http.Header
	Body    []byte
}

func newMockServer() *mockServer {
	m := &mockServer{
		handlers: make(map[string]http.HandlerFunc),
		requests: make([]mockRequest, 0),
	}

	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Record request
		body, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		m.requests = append(m.requests, mockRequest{
			Method:  r.Method,
			Path:    r.URL.Path,
			Headers: r.Header.Clone(),
			Body:    body,
		})

		// Find handler
		key := r.Method + " " + r.URL.Path
		handler := m.handlers[key]
		if handler == nil {
			// Try wildcard
			handler = m.handlers[r.Method+" *"]
		}
		m.mu.Unlock()

		if handler != nil {
			handler(w, r)
		} else {
			http.NotFound(w, r)
		}
	}))

	return m
}

func (m *mockServer) handle(method, path string, handler http.HandlerFunc) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handlers[method+" "+path] = handler
}

func (m *mockServer) getRequests() []mockRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]mockRequest, len(m.requests))
	copy(result, m.requests)
	return result
}

func (m *mockServer) clearRequests() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = m.requests[:0]
}

// streamHandler creates a mock handler that simulates a durable stream.
type streamHandler struct {
	contentType string
	data        []byte
	offset      int
	etag        string
}

func newStreamHandler(contentType string) *streamHandler {
	return &streamHandler{
		contentType: contentType,
		offset:      0,
		etag:        "initial",
	}
}

func (h *streamHandler) handleCreate(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(headerStreamOffset, strconv.Itoa(h.offset))
	w.Header().Set(headerContentType, h.contentType)
	w.WriteHeader(http.StatusCreated)
}

func (h *streamHandler) handleHead(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(headerStreamOffset, strconv.Itoa(h.offset))
	w.Header().Set(headerContentType, h.contentType)
	w.Header().Set(headerETag, h.etag)
	w.WriteHeader(http.StatusOK)
}

func (h *streamHandler) handleAppend(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	h.data = append(h.data, body...)
	h.offset += len(body)
	h.etag = "etag-" + strconv.Itoa(h.offset)

	w.Header().Set(headerStreamOffset, strconv.Itoa(h.offset))
	w.Header().Set(headerETag, h.etag)
	w.WriteHeader(http.StatusOK)
}

func (h *streamHandler) handleRead(w http.ResponseWriter, r *http.Request) {
	offsetStr := r.URL.Query().Get("offset")
	offset := 0
	if offsetStr != "" && offsetStr != "-1" {
		offset, _ = strconv.Atoi(offsetStr)
	}

	w.Header().Set(headerContentType, h.contentType)
	w.Header().Set(headerStreamOffset, strconv.Itoa(h.offset))
	w.Header().Set(headerStreamUpToDate, "true")
	w.Header().Set(headerETag, h.etag)

	if offset < len(h.data) {
		w.WriteHeader(http.StatusOK)
		w.Write(h.data[offset:])
	} else {
		w.WriteHeader(http.StatusNoContent)
	}
}

func (h *streamHandler) handleDelete(w http.ResponseWriter, r *http.Request) {
	h.data = nil
	h.offset = 0
	w.WriteHeader(http.StatusOK)
}

// Helper to setup mock server with stream handlers
func setupMockStream(t *testing.T, path string, contentType string) (*mockServer, *streamHandler) {
	server := newMockServer()
	handler := newStreamHandler(contentType)

	server.handle("PUT", path, handler.handleCreate)
	server.handle("HEAD", path, handler.handleHead)
	server.handle("POST", path, handler.handleAppend)
	server.handle("GET", path, handler.handleRead)
	server.handle("DELETE", path, handler.handleDelete)

	t.Cleanup(func() {
		server.Close()
	})

	return server, handler
}

// Helper functions for JSON assertions
func assertJSONEqual(t *testing.T, expected, actual string) {
	t.Helper()
	var expectedObj, actualObj interface{}
	if err := json.Unmarshal([]byte(expected), &expectedObj); err != nil {
		t.Fatalf("Failed to parse expected JSON: %v", err)
	}
	if err := json.Unmarshal([]byte(actual), &actualObj); err != nil {
		t.Fatalf("Failed to parse actual JSON: %v", err)
	}

	expectedBytes, _ := json.Marshal(expectedObj)
	actualBytes, _ := json.Marshal(actualObj)

	if string(expectedBytes) != string(actualBytes) {
		t.Errorf("JSON mismatch:\nExpected: %s\nActual: %s", expectedBytes, actualBytes)
	}
}
