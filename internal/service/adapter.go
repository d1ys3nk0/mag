package service

import (
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	"github.com/d1ys3nk0/mag/internal/config"
)

var resourceID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,200}$`)

type matchedRoute struct {
	config.ServiceRoute
	kind string
	id   string
	file string
}

func (b backend) match(method, path string) (matchedRoute, bool) {
	segments := strings.Split(path, "/")
	for _, route := range b.Routes {
		if method != route.Method {
			continue
		}
		pattern := strings.Split(route.Path, "/")
		if len(pattern) != len(segments) {
			continue
		}
		m := matchedRoute{ServiceRoute: route, kind: config.ServiceOperation(b.Adapter, method, route.Path)}
		matches := true
		for i, segment := range pattern {
			value := segments[i]
			switch segment {
			case "{id}":
				m.id = value
				matches = resourceID.MatchString(value)
			case "{file}":
				m.file = value
				matches = resourceID.MatchString(value)
			default:
				matches = segment == value
			}
			if !matches {
				break
			}
		}
		if matches {
			if m.Operation == "" {
				m.Operation = m.kind
			}
			if m.Operation == "" {
				m.Operation = method + " " + route.Path
			}
			return m, true
		}
	}
	return matchedRoute{}, false
}

func (b backend) statusPath(id string) string {
	switch b.Adapter {
	case "mineru":
		return "/v1/tasks/" + id
	case "pyannote":
		return "/v1/jobs/" + id
	default:
		return "/v1/videos/" + id
	}
}

type metadata struct {
	id, state string
	files     []string
	units     map[string]float64
	missing   []string
	body      []byte
}

type fileStatus struct {
	ID     string `json:"file_id"`
	Status string `json:"status"`
	Pages  *int64 `json:"page_count"`
	Parse  struct {
		Pages *int64 `json:"page_count"`
	} `json:"parse"`
}

func (b backend) metadata(body []byte, root string) (metadata, error) {
	var wire struct {
		ID       string       `json:"id"`
		Task     string       `json:"task_id"`
		Status   string       `json:"status"`
		Files    []fileStatus `json:"files"`
		Pages    *int64       `json:"page_count"`
		Duration *float64     `json:"duration_seconds"`
		Seconds  *float64     `json:"seconds"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return metadata{}, err
	}
	m := metadata{id: wire.ID, body: body}
	if b.Adapter == "mineru" {
		m.id = wire.Task
		for _, file := range wire.Files {
			if !resourceID.MatchString(file.ID) {
				return metadata{}, errors.New("invalid upstream file ID")
			}
			m.files = append(m.files, file.ID)
		}
		var err error
		m.body, err = rewriteMinerULinks(body, root, m.id, m.files)
		if err != nil {
			return metadata{}, err
		}
	}
	if !resourceID.MatchString(m.id) {
		return metadata{}, errors.New("invalid upstream job ID")
	}
	switch wire.Status {
	case "completed", "partial":
		m.state = "success"
	case "canceled", "cancelled":
		m.state = "cancelled"
	case "failed":
		m.state = "failed"
	case "waiting-file", "pending", "queued", "running", "in_progress", "cancelling":
		return m, nil
	default:
		return metadata{}, errors.New("unknown upstream job status")
	}
	m.units = map[string]float64{}
	switch b.Adapter {
	case "mineru":
		var documents, pages float64
		missingPages := false
		for _, f := range wire.Files {
			if f.Status != "completed" && (f.Status != "" || wire.Status == "partial") {
				continue
			}
			documents++
			count := f.Pages
			if count == nil {
				count = f.Parse.Pages
			}
			if count == nil || *count < 0 {
				missingPages = true
			} else {
				pages += float64(*count)
			}
		}
		if wire.Status == "completed" && len(wire.Files) == 0 {
			documents = 1
			missingPages = true
		}
		if wire.Files != nil || documents > 0 {
			m.units["documents"] = documents
		} else {
			m.missing = append(m.missing, "documents")
			missingPages = true
		}
		switch {
		case wire.Pages != nil && *wire.Pages >= 0:
			m.units["pages"] = float64(*wire.Pages)
		case !missingPages || pages > 0:
			m.units["pages"] = pages
		}
		if missingPages && (wire.Pages == nil || *wire.Pages < 0) {
			m.missing = append(m.missing, "pages")
		}
	case "pyannote":
		if m.state == "success" {
			m.measure("audio_seconds", wire.Duration)
		}
	case "video":
		if m.state == "success" {
			m.units["jobs"] = 1
		}
		m.measure("generated_seconds", wire.Seconds)
	}
	return m, nil
}

func (m *metadata) measure(name string, value *float64) {
	if value == nil || *value < 0 {
		m.missing = append(m.missing, name)
	} else {
		m.units[name] = *value
	}
}

// Recreate links from the validated IDs instead of forwarding upstream locations or upload headers.
func rewriteMinerULinks(body []byte, root, id string, ids []string) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return body, nil
	}
	var files []map[string]json.RawMessage
	if err := json.Unmarshal(doc["files"], &files); err != nil {
		return nil, err
	}
	for i, file := range files {
		base := root + "/v1/tasks/" + id + "/uploads/" + ids[i]
		if upload := file["upload"]; len(upload) > 0 && string(upload) != "null" {
			safe, err := json.Marshal(struct {
				URL     string            `json:"url"`
				Headers map[string]string `json:"headers"`
			}{base, map[string]string{"content-type": "application/octet-stream"}})
			if err != nil {
				return nil, err
			}
			file["upload"] = safe
		}
		if result := file["result_url"]; len(result) > 0 && string(result) != "null" {
			safe, err := json.Marshal(root + "/v1/files/" + ids[i] + "/content")
			if err != nil {
				return nil, err
			}
			file["result_url"] = safe
		}
	}
	safe, err := json.Marshal(files)
	if err != nil {
		return nil, err
	}
	doc["files"] = safe
	return json.Marshal(doc)
}
