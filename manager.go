package main

import (
	"bufio"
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
var standardMetadata = "__metadata.json"
var standardTemplatePath = "template"
var standardMainScript = "main.py"

// --- Structs ---
type Log struct {
	Timestamp int64  `json:"timestamp"`
	Message   string `json:"message"`
}

type Pipeline struct {
	Name   string `json:"name"`
	Active bool   `json:"active"`
	logs   []Log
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
			pipeline, err := LoadMetadata(id)
			if err != nil {
				log.Printf("Failed to load pipeline '%s': %v", id, err)
				continue
			}
			pm.pipelines[id] = pipeline
			if pipeline.Active {
				pm.pipelines[id].Active = false // Reset active state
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

	log.Printf("Copying template files for '%s'...", processName)
	//copy template dir into standard/<id>
	if err := copyDir(standardTemplatePath, processPath); err != nil {
		return fmt.Errorf("failed to copy template files: %w", err)
	}

	pm.mu.Lock()
	pm.pipelines[processId] = &Pipeline{Name: processName, logs: []Log{}, Active: false, cmd: nil}
	pm.mu.Unlock()

	err := SaveMetadata(pm.pipelines[processId], processId)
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

	SaveMetadata(p, id)

	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()

	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			text := scanner.Text()
			pm.mu.Lock()
			p := pm.pipelines[id]
			p.logs = append(p.logs, Log{
				Timestamp: time.Now().Unix(),
				Message:   text,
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
	SaveMetadata(p, id)

	return nil
}

func (pm *PipelineManager) Status() (map[string]*Pipeline, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	return pm.pipelines, nil
}

func (pm *PipelineManager) Delete(id string) error {
	pm.mu.Lock()
	p, exists := pm.pipelines[id]
	if !exists {
		pm.mu.Unlock()
		return fmt.Errorf("pipeline with ID %s does not exist", id)
	}
	if p.Active {
		pm.mu.Unlock()
		return fmt.Errorf("cannot delete active pipeline with ID %s", id)
	}
	delete(pm.pipelines, id)
	pm.mu.Unlock()

	processPath := filepath.Join(standardPath, id)
	if err := os.RemoveAll(processPath); err != nil {
		return fmt.Errorf("failed to delete pipeline directory: %w", err)
	}

	log.Printf("Successfully deleted pipeline with ID %s", id)
	return nil
}

// --- Helper Functions ---

func LoadMetadata(id string) (*Pipeline, error) {
	var p Pipeline
	err := loadJSON(filepath.Join(standardPath, id, standardMetadata), &p)
	if err != nil {
		return nil, fmt.Errorf("failed to load pipeline metadata: %w", err)
	}
	return &p, nil
}

func SaveMetadata(p *Pipeline, id string) error {
	return saveJSON(p, filepath.Join(standardPath, id, standardMetadata))
}
