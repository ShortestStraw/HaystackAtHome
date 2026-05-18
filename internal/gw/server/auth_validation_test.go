package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCreateTask_MissingAccessKey(t *testing.T) {
	srv := setupTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/123", nil)
	// Нет заголовка AccessKey
	_, err := srv.CreateTask(req)
	if err == nil {
		t.Error("Expected error when AccessKey header is missing")
	}
}

func TestCreateTask_InvalidDateFormat(t *testing.T) {
	srv := setupTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/123", nil)
	req.Header.Set("AccessKey", "admin")
	req.Header.Set("x-date", "invalid-date")
	task, _ := srv.CreateTask(req)
	task.SecretKey = getSecret(task.Server, task.AccessKey)
	err := CheckSignature(task, req)
	if err == nil {
		t.Error("Expected error when x-date header has invalid format")
	}
}

func TestCreateTask_UnsupportedMethod(t *testing.T) {
	srv := setupTestServer(t)
	req := httptest.NewRequest(http.MethodPatch, "/123", nil)
	req.Header.Set("AccessKey", "admin")
	req.Header.Set("x-date", time.Now().Format(time.RFC3339))
	_, err := srv.CreateTask(req)
	if err != ErrNoSuchTask {
		t.Errorf("Expected ErrNoSuchTask, got %v", err)
	}
}

func TestCreateTask_InvalidPathFormat(t *testing.T) {
	srv := setupTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "/not-a-number", nil)
	req.Header.Set("AccessKey", "admin")
	req.Header.Set("x-date", time.Now().Format(time.RFC3339))
	_, err := srv.CreateTask(req)
	if err == nil {
		t.Error("Expected error for non-numeric path")
	}
}

func TestPutTask_EmptyBody(t *testing.T) {
	srv := setupTestServer(t)
	req := httptest.NewRequest(http.MethodPut, "/456", nil)
	req.Header.Set("AccessKey", "admin")
	req.Header.Set("x-date", time.Now().Format(time.RFC3339))
	w := httptest.NewRecorder()

	task := &Task{AccessKey: "admin", SecretKey: "admin", Type: PutObjectTask, Handler: PutTask, Server: srv}
	task.Handler(task, w, req)

	// Большинство шлюзов отклоняют PUT без тела
	if w.Code != http.StatusBadRequest {
		t.Errorf("PUT with empty body should return 400, got %d", w.Code)
	}
}
