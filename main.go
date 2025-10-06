package main

import (
	"encoding/json"
	"net/http"
)

var manager *PipelineManager

func main() {
	manager = NewPipelineManager()

	router := http.NewServeMux()
	router.HandleFunc("PUT /pipeline/create", handleCreatePipeline)
	router.HandleFunc("GET /pipeline/run", handleRunPipeline)
	router.HandleFunc("GET /pipeline/status", handlePipelineStatus)
	router.HandleFunc("GET /pipeline/stop", handleStopPipeline)
	router.HandleFunc("DELETE /pipeline/delete", handleDeletePipeline)

	http.ListenAndServe(":8080", router)

}

func handleCreatePipeline(w http.ResponseWriter, r *http.Request) {

	reqName := r.URL.Query().Get("name")
	if reqName == "" {
		http.Error(w, "Missing pipeline name", http.StatusBadRequest)
		return
	}

	if err := manager.CreatePipeline(reqName); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
}

func handleRunPipeline(w http.ResponseWriter, r *http.Request) {

	reqID := r.URL.Query().Get("id")
	if reqID == "" {
		http.Error(w, "Missing pipeline ID", http.StatusBadRequest)
		return
	}

	if err := manager.Execute(reqID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
}

func handlePipelineStatus(w http.ResponseWriter, r *http.Request) {

	statuses, err := manager.Status()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	json.NewEncoder(w).Encode(statuses)
}

func handleStopPipeline(w http.ResponseWriter, r *http.Request) {
	reqID := r.URL.Query().Get("id")
	if reqID == "" {
		http.Error(w, "Missing pipeline ID", http.StatusBadRequest)
		return
	}

	if err := manager.Stop(reqID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func handleDeletePipeline(w http.ResponseWriter, r *http.Request) {
	reqID := r.URL.Query().Get("id")
	if reqID == "" {
		http.Error(w, "Missing pipeline ID", http.StatusBadRequest)
		return
	}

	if err := manager.Delete(reqID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}
