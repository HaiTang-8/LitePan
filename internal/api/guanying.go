package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"litepan/internal/domain"
	"litepan/internal/guanying"
)

func (h *Handler) listGuanyingConfigs(w http.ResponseWriter, r *http.Request) {
	if h.guanying == nil {
		writeErr(w, domain.Errf(domain.CodeNotImplement))
		return
	}
	writeOK(w, h.guanying.State())
}

func (h *Handler) replaceGuanyingConfigs(w http.ResponseWriter, r *http.Request) {
	if h.guanying == nil {
		writeErr(w, domain.Errf(domain.CodeNotImplement))
		return
	}
	var in struct {
		Items []guanying.UpdateRequest `json:"items"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeErr(w, domain.Errorf(domain.CodeValidation, "请求体格式错误"))
		return
	}
	state, err := h.guanying.Replace(r.Context(), in.Items)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, state)
}

func (h *Handler) testGuanyingConfig(w http.ResponseWriter, r *http.Request) {
	if h.guanying == nil {
		writeErr(w, domain.Errf(domain.CodeNotImplement))
		return
	}
	var in guanying.UpdateRequest
	err := json.NewDecoder(r.Body).Decode(&in)
	if err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, domain.Errorf(domain.CodeValidation, "请求体格式错误"))
		return
	}
	var res guanying.TestResult
	if err == nil {
		res, err = h.guanying.TestUpdate(r.Context(), in)
	} else {
		res, err = h.guanying.Test(r.Context())
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, res)
}

func (h *Handler) listGuanyingStorages(w http.ResponseWriter, r *http.Request) {
	if h.guanying == nil {
		writeErr(w, domain.Errf(domain.CodeNotImplement))
		return
	}
	data, err := h.guanying.ListStorages(r.Context(), r.URL.Query().Get("config_id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, data)
}

func (h *Handler) refreshGuanying(w http.ResponseWriter, r *http.Request) {
	if h.guanying == nil {
		writeErr(w, domain.Errf(domain.CodeNotImplement))
		return
	}
	var in guanying.RefreshRequest
	err := json.NewDecoder(r.Body).Decode(&in)
	if err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, domain.Errorf(domain.CodeValidation, "请求体格式错误"))
		return
	}
	result, err := h.guanying.Refresh(r.Context(), in)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeOK(w, result)
}
