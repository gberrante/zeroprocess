package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/google/uuid"
)

var standardPath = "daemons"
var standardMainScript = "main.py"

// --- Structs ---
type Log struct {
	Timestamp int64  `json:"timestamp"`
	Message   string `json:"message"`
}

type PipelineMetadata struct {
	Name   string `json:"name"`
	ID     string `json:"id"`
	Active bool   `json:"active"`
}

type Pipeline struct {
	Name   string `json:"name"`
	Logs   []Log  `json:"logs"`
	Active bool   `json:"active"`
	cmd    *exec.Cmd
}

type PipelineManager struct {
	pipelines map[string]*Pipeline
	mu        sync.RWMutex
}

// --- Manager Methods ---

func NewPipelineManager() *PipelineManager {
	// Create the base directory if it doesn't exist
	_ = os.MkdirAll(standardPath, 0755)

	pm := &PipelineManager{
		pipelines: make(map[string]*Pipeline),
	}
	if err := pm.LoadPipelinesFromDisk(); err != nil {
		log.Fatalf("Failed to load pipelines from disk: %v", err)
	}
	return pm
}

func (pm *PipelineManager) LoadPipelinesFromDisk() error {
	log.Println("Loading existing pipelines from disk...")
	entries, err := os.ReadDir(standardPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	for _, entry := range entries {
		if entry.IsDir() {
			id := entry.Name()
			pipeline, err := LoadState(id)
			if err != nil {
				log.Printf("Failed to load pipeline '%s': %v", id, err)
				continue
			}
			pm.pipelines[id] = pipeline
			if pipeline.Active {
				err = pm.Execute(id)
				if err != nil {
					log.Printf("Failed to execute pipeline '%s': %v", id, err)
				}
			}
		}
	}
	return nil
}

func (pm *PipelineManager) CreatePipeline(processName string) error {
	processId := uuid.New().String()
	processPath := filepath.Join(standardPath, processId)

	log.Printf("Creating venv for '%s'...", processName)
	cmd := exec.Command("python3", "-m", "venv", filepath.Join(processPath, "venv"))
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("failed to create venv: %w", err)
	}

	pluginsPath := filepath.Join(processPath, "plugins")
	_ = os.MkdirAll(pluginsPath, 0755)
	initFile, _ := os.Create(filepath.Join(pluginsPath, "__init__.py"))
	initFile.Close()

	if err := copyFile(standardMainScript, filepath.Join(processPath, standardMainScript)); err != nil {
		return fmt.Errorf("failed to copy main.py: %w", err)
	}

	pm.mu.Lock()
	pm.pipelines[processId] = &Pipeline{Name: processName, Logs: []Log{}, Active: false, cmd: nil}
	pm.mu.Unlock()

	err := SaveState(pm.pipelines[processId], processId)
	if err != nil {
		return fmt.Errorf("failed to save pipeline state: %w", err)
	}

	log.Printf("Successfully created pipeline '%s' with ID %s", processName, processId)
	return nil
}

func (pm *PipelineManager) Execute(id string) error {
	pm.mu.Lock()
	p, exists := pm.pipelines[id]
	if !exists {
		pm.mu.Unlock()
		return fmt.Errorf("pipeline with ID %s does not exist", id)
	}
	if p.Active {
		pm.mu.Unlock()
		return fmt.Errorf("pipeline with ID %s is already running", id)
	}

	venvBinPath := "bin"
	if runtime.GOOS == "windows" {
		venvBinPath = "Scripts"
	}

	pythonExecutable := filepath.Join(standardPath, id, "venv", venvBinPath, "python3")
	absPythonPath, err := filepath.Abs(pythonExecutable)
	if err != nil {
		pm.mu.Unlock()
		return fmt.Errorf("failed to get absolute path of python executable: %w", err)
	}

	cmd := exec.Command(absPythonPath, standardMainScript)
	cmd.Dir = filepath.Join(standardPath, id)
	p.cmd = cmd
	p.Active = true
	pm.mu.Unlock() // Unlock early so scanners can lock

	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()

	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			pm.mu.Lock()
			p := pm.pipelines[id]
			p.Logs = append(p.Logs, Log{
				Timestamp: time.Now().Unix(),
				Message:   scanner.Text(),
			})
			pm.mu.Unlock()

		}
	}()
	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			log.Printf("[%s | ERR] %s", id, scanner.Text())
		}
	}()

	if err := cmd.Start(); err != nil {
		pm.Stop(id)
		return fmt.Errorf("error starting pipeline '%s': %w", id, err)
	}
	log.Printf("Pipeline '%s' started with PID %d", id, cmd.Process.Pid)

	go func() {
		err := cmd.Wait()
		if err != nil {
			log.Printf("Pipeline '%s' finished with error: %v", id, err)
		} else {
			log.Printf("Pipeline '%s' finished successfully.", id)
		}

		pm.Stop(id)
	}()
	return nil
}

func (pm *PipelineManager) Stop(id string) error {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	p, exists := pm.pipelines[id]
	if !exists {
		return fmt.Errorf("pipeline '%s' is not registered", id)
	}

	if !p.Active || p.cmd == nil || p.cmd.Process == nil {
		return fmt.Errorf("pipeline '%s' is not active", id)
	}

	//check if cmd already finished
	if p.cmd.ProcessState == nil {
		log.Printf("Stopping pipeline '%s' (PID: %d)...", id, p.cmd.Process.Pid)
		err := p.cmd.Process.Kill()
		if err != nil {
			return fmt.Errorf("failed to stop pipeline '%s': %w", id, err)
		}

		log.Printf("Pipeline '%s' stopped.", id)
	}

	p.Active = false
	p.cmd = nil
	SaveState(p, id)

	return nil
}

func (pm *PipelineManager) Status() (map[string]*Pipeline, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	return pm.pipelines, nil
}

func SaveState(p *Pipeline, id string) error {
	metadata := PipelineMetadata{Name: p.Name, ID: id, Active: p.Active}
	metadataJSON, _ := json.MarshalIndent(metadata, "", "  ")
	return makeFile(string(metadataJSON), filepath.Join(standardPath, id, "metadata.json"))
}

func LoadState(id string) (*Pipeline, error) {
	var metadata PipelineMetadata
	metadataJSON, err := os.ReadFile(filepath.Join(standardPath, id, "metadata.json"))
	if err != nil {
		return nil, fmt.Errorf("failed to read metadata.json: %w", err)
	}
	if err := json.Unmarshal(metadataJSON, &metadata); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata.json: %w", err)
	}

	return &Pipeline{
		Name:   metadata.Name,
		Logs:   []Log{},
		Active: metadata.Active,
		cmd:    nil,
	}, nil
}
