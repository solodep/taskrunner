package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

type submitRequest struct {
	ID             string `json:"id"`
	DatasetID      string `json:"dataset_id"`
	DatasetVersion string `json:"dataset_version"`
}

// Простой разбор JSON через стандартный декодер.
func decodeSubmit(body []byte) (submitRequest, error) {
	var req submitRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return submitRequest{}, errors.New("bad json body")
	}
	if _, err := dec.Token(); err != io.EOF {
		return submitRequest{}, errors.New("extra json data")
	}
	if !uuid.MatchString(req.ID) || strings.TrimSpace(req.DatasetID) == "" || strings.TrimSpace(req.DatasetVersion) == "" {
		return submitRequest{}, errors.New("need id, dataset_id, dataset_version")
	}
	return req, nil
}
