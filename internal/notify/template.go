// Package notify provides async, best-effort Slack notifications for
// deploy-observer outcome events.
package notify

import (
	"bytes"
	"strings"
	"text/template"
)

// TemplateData carries all fields available to Slack message templates.
type TemplateData struct {
	Kind, Namespace, Name string
	RevisionID            string
	Event                 string  // success|failure|error|timeout
	ExitCode              int     // failure only; 0 otherwise
	DurationSeconds       float64 // script wall-clock (success/failure); health-wait (timeout); 0 for error
	ErrorMessage          string  // error/timeout; else ""
	StderrTail            string  // failure: last 256 chars of stderr; else ""
	Timestamp             string  // RFC3339 UTC at send time
	ClusterID, ObserverID string  // from env CLUSTER_ID / OBSERVER_ID at startup; else ""
}

// newFuncMap returns a safe FuncMap for notification templates.
// Only formatting helpers are included; no env/exec/file/network funcs.
// printf is already a text/template builtin and is NOT re-added here.
func newFuncMap() template.FuncMap {
	return template.FuncMap{
		"upper":     strings.ToUpper,
		"lower":     strings.ToLower,
		"trimSpace": strings.TrimSpace,
	}
}

// parseTemplate compiles a template string with the safe FuncMap.
func parseTemplate(name, text string) (*template.Template, error) {
	return template.New(name).Funcs(newFuncMap()).Parse(text)
}

// renderTemplate executes a compiled template against data and returns the result.
func renderTemplate(t *template.Template, data TemplateData) (string, error) {
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}
