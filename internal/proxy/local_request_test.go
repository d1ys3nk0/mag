package proxy

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http/httptest"
	"testing"
)

func TestMultipartModelPreservesOriginalBody(t *testing.T) {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	_ = form.WriteField("model", "whisper")
	file, _ := form.CreateFormFile("file", "audio.wav")
	_, _ = file.Write([]byte("synthetic audio"))
	_ = form.Close()
	original := append([]byte(nil), body.Bytes()...)
	request := httptest.NewRequest("POST", "/v1/audio/transcriptions", bytes.NewReader(original))
	request.Header.Set("Content-Type", form.FormDataContentType())
	var model string
	if status := inspectLocalRequest(request, nil, &model); status != 0 || model != "whisper" {
		t.Fatalf("status=%d model=%q", status, model)
	}
	actual, _ := io.ReadAll(request.Body)
	if !bytes.Equal(actual, original) {
		t.Fatal("multipart payload changed")
	}
}
