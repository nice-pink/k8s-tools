// Package executor runs playbook bash scripts in isolated temp directories
// with process-group kill on timeout or cancellation.
package executor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/nice-pink/deploy-observer/internal/config"
)

// Result captures the outcome of a script run.
type Result struct {
	ExitCode int
	Stdout   string
	Stderr   string
	Duration time.Duration
}

// Executor runs bash scripts for a playbook entry.
type Executor struct {
	client kubernetes.Interface
}

// New creates an Executor backed by the given client (used to fetch ConfigMap scripts).
func New(client kubernetes.Interface) *Executor {
	return &Executor{client: client}
}

// Run executes the script defined in entry with the given environment.
// The script is written to a per-run temp dir (mode 0700) and run under bash.
// On timeout or context cancellation, the entire process group is killed.
func (e *Executor) Run(ctx context.Context, entry *config.PlaybookEntry, env []string) (*Result, error) {
	// Resolve script content.
	scriptContent, source, err := e.readScript(ctx, entry)
	if err != nil {
		return nil, &ScriptReadError{Source: source, Cause: err}
	}

	// Create isolated temp dir.
	tmpDir, err := os.MkdirTemp("", "deploy-observer-*")
	if err != nil {
		return nil, fmt.Errorf("mkdirtemp: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	// Set dir permissions to 0700.
	if err := os.Chmod(tmpDir, 0700); err != nil {
		return nil, fmt.Errorf("chmod tmpdir: %w", err)
	}

	scriptPath := filepath.Join(tmpDir, "script.sh")
	if err := os.WriteFile(scriptPath, []byte(scriptContent), 0700); err != nil {
		return nil, fmt.Errorf("write script: %w", err)
	}

	// Build context with scriptTimeout.
	timeout := entry.ScriptTimeout.D()
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(runCtx, "bash", scriptPath)
	cmd.Env = env
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	// Place the process in its own process group so we can kill the entire tree.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	start := time.Now()

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("exec start: %w", err)
	}

	// Wait for command or context cancellation.
	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()

	select {
	case waitErr := <-waitDone:
		dur := time.Since(start)
		exitCode := 0
		if waitErr != nil {
			if exitErr, ok := waitErr.(*exec.ExitError); ok {
				exitCode = exitErr.ExitCode()
			} else {
				return nil, waitErr
			}
		}
		return &Result{
			ExitCode: exitCode,
			Stdout:   stdout.String(),
			Stderr:   stderr.String(),
			Duration: dur,
		}, nil

	case <-runCtx.Done():
		dur := time.Since(start)
		// Kill the entire process group.
		if cmd.Process != nil {
			pgid := cmd.Process.Pid
			// SysProcAttr{Setpgid:true} places the child in pgid == child pid.
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		// Drain wait.
		<-waitDone
		return nil, &TimeoutError{
			Timeout:  timeout,
			Duration: dur,
			Stderr:   stderr.String(),
		}
	}
}

// ScriptReadError is returned when the script content cannot be retrieved
// (e.g. ConfigMap not found, missing key).
type ScriptReadError struct {
	Source string
	Cause  error
}

func (e *ScriptReadError) Error() string {
	return fmt.Sprintf("script read failed (%s): %v", e.Source, e.Cause)
}

func (e *ScriptReadError) Unwrap() error { return e.Cause }

// TimeoutError is returned when a script exceeds its scriptTimeout.
type TimeoutError struct {
	Timeout  time.Duration
	Duration time.Duration
	Stderr   string
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("script timed out after %s (limit %s)", e.Duration.Round(time.Second), e.Timeout)
}

// readScript returns the script body and a human-readable source label.
func (e *Executor) readScript(ctx context.Context, entry *config.PlaybookEntry) (content, source string, err error) {
	if entry.Script.Inline != "" {
		return entry.Script.Inline, "inline", nil
	}
	if entry.Script.ConfigMapRef == nil {
		return "", "", fmt.Errorf("script spec is empty")
	}
	ref := entry.Script.ConfigMapRef
	ns := ref.Namespace
	if ns == "" {
		ns = entry.Resource.Namespace
	}
	source = fmt.Sprintf("configmap/%s/%s[%s]", ns, ref.Name, ref.Key)

	cm, err := e.client.CoreV1().ConfigMaps(ns).Get(ctx, ref.Name, metav1.GetOptions{})
	if err != nil {
		return "", source, fmt.Errorf("get configmap: %w", err)
	}
	val, ok := cm.Data[ref.Key]
	if !ok {
		return "", source, fmt.Errorf("key %q not found in configmap %s/%s", ref.Key, ns, ref.Name)
	}
	return val, source, nil
}
