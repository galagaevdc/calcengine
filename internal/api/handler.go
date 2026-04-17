package api

import (
	"encoding/json"
	"net/http"
	"strings"

	"calcengine/internal/model"
	"calcengine/internal/scheduler"
	"calcengine/internal/store"
)

type Handler struct {
	scheduler *scheduler.Scheduler
	mysql     *store.MySQL
}

func NewHandler(sched *scheduler.Scheduler, mysql *store.MySQL) *Handler {
	return &Handler{scheduler: sched, mysql: mysql}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/trigger":
		h.trigger(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/api/jobs":
		h.listJobs(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/jobs/"):
		h.getJob(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *Handler) trigger(w http.ResponseWriter, r *http.Request) {
	job, err := h.scheduler.TriggerManual(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"job_id": job.ID, "status": string(job.Status)})
}

func (h *Handler) listJobs(w http.ResponseWriter, r *http.Request) {
	jobs, err := h.mysql.ListJobs(r.Context(), 20)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/jobs/")
	job, err := h.mysql.GetJob(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	checkpoints, err := h.mysql.GetAllCheckpoints(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"job":         job,
		"checkpoints": checkpoints,
	})
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

type TriggerResponse struct {
	JobID  string           `json:"job_id"`
	Status model.JobStatus  `json:"status"`
}
