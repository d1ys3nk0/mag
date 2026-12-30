package proxy

import (
	"bytes"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
)

// inspectLocalRequest authorizes the model while preserving the original request body.
func inspectLocalRequest(r *http.Request, policy modelPolicy, modelID *string, inspected ...func([]byte)) int {
	if r.URL.Path != "/v1/audio/transcriptions" && !strings.HasSuffix(r.URL.Path, "/v1/audio/transcriptions") {
		status := inspectRequest(r, policy, modelID, false, inspected...)
		if status == 0 && *modelID == "" {
			return http.StatusBadRequest
		}
		return status
	}
	if enc := strings.TrimSpace(r.Header.Get("Content-Encoding")); enc != "" && !strings.EqualFold(enc, "identity") {
		return http.StatusUnsupportedMediaType
	}
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "multipart/form-data" || params["boundary"] == "" {
		return http.StatusUnsupportedMediaType
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxPayload+1))
	if err != nil {
		return http.StatusBadRequest
	}
	_ = r.Body.Close()
	if len(raw) > maxPayload {
		return http.StatusRequestEntityTooLarge
	}
	reader := multipart.NewReader(bytes.NewReader(raw), params["boundary"])
	found := false
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return http.StatusBadRequest
		}
		if strings.EqualFold(part.FormName(), "model") {
			if part.FormName() != "model" || found || part.FileName() != "" {
				return http.StatusBadRequest
			}
			value, err := io.ReadAll(io.LimitReader(part, 4097))
			if err != nil || len(value) > 4096 {
				return http.StatusBadRequest
			}
			*modelID = string(value)
			found = true
		}
		_ = part.Close()
	}
	if !found || *modelID == "" {
		return http.StatusBadRequest
	}
	if policy != nil && !policy.Allows(*modelID) {
		return http.StatusForbidden
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.ContentLength = int64(len(raw))
	return 0
}
