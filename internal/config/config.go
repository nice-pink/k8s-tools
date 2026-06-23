// Package config parses and validates config.yaml and playbook.yaml.
package config

import (
	"fmt"
	"os"
	"strings"
	"text/template"
	"time"

	"gopkg.in/yaml.v3"
)

// slackTemplateFuncMap is the same allow-listed FuncMap used by notify.parseTemplate.
// Duplicated here so config can validate templates without importing notify (cycle).
var slackTemplateFuncMap = template.FuncMap{
	"upper":     strings.ToUpper,
	"lower":     strings.ToLower,
	"trimSpace": strings.TrimSpace,
}

// Duration wraps time.Duration with string YAML support ("10m", "1h30m").
type Duration time.Duration

// UnmarshalYAML implements yaml.Unmarshaler for Duration.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", value.Value, err)
	}
	*d = Duration(parsed)
	return nil
}

// D returns the underlying time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// ---- Notification config structs ----

// NotificationsConfig is the top-level notifications block in config.yaml.
type NotificationsConfig struct {
	Slack SlackConfig `yaml:"slack"`
}

// SlackConfig carries global Slack notification defaults.
type SlackConfig struct {
	Channel     string                      `yaml:"channel"`
	MinInterval Duration                    `yaml:"minInterval,omitempty"`
	Events      map[string]SlackEventConfig `yaml:"events"` // keys: success|failure|error|timeout
}

// SlackEventConfig holds the template string for a single event type.
type SlackEventConfig struct {
	Template string `yaml:"template"`
}

// PlaybookSlackOverride carries per-resource Slack overrides in playbook.yaml.
type PlaybookSlackOverride struct {
	Channel string                      `yaml:"channel,omitempty"`
	Events  map[string]SlackEventConfig `yaml:"events,omitempty"`
}

// validSlackEventKeys is the set of supported notification event names.
var validSlackEventKeys = map[string]bool{
	"success": true,
	"failure": true,
	"error":   true,
	"timeout": true,
}

// ---- config.yaml ----

// Config holds all observed resources.
type Config struct {
	Resources     []ResourceConfig    `yaml:"resources"`
	Notifications NotificationsConfig `yaml:"notifications"`
}

// ResourceConfig describes a single watched workload.
type ResourceConfig struct {
	Kind          string   `yaml:"kind"`
	Namespace     string   `yaml:"namespace"`
	Name          string   `yaml:"name"`
	HealthTimeout Duration `yaml:"healthTimeout"`
}

// Key returns the canonical "namespace/kind/name" key used as queue key and
// RevisionStore key.
func (r ResourceConfig) Key() string {
	return r.Namespace + "/" + r.Kind + "/" + r.Name
}

// ValidKinds is the set of supported workload kinds.
var ValidKinds = map[string]bool{
	"Deployment":  true,
	"StatefulSet": true,
	"DaemonSet":   true,
	"Rollout":     true,
}

const defaultHealthTimeout = 15 * time.Minute

// LoadConfig reads and validates config.yaml from path.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}
	// Validate global Slack event keys and template syntax (no token check yet —
	// that requires the merged resource+playbook picture, done in LoadPlaybook).
	if err := validateSlackConfigSyntax(&cfg.Notifications.Slack); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func validateConfig(cfg *Config) error {
	if len(cfg.Resources) == 0 {
		return fmt.Errorf("config: resources list is empty")
	}
	seen := map[string]bool{}
	for i, r := range cfg.Resources {
		if !ValidKinds[r.Kind] {
			return fmt.Errorf("config[%d]: invalid kind %q (must be Deployment|StatefulSet|DaemonSet|Rollout)", i, r.Kind)
		}
		if r.Namespace == "" {
			return fmt.Errorf("config[%d]: namespace is required", i)
		}
		if r.Name == "" {
			return fmt.Errorf("config[%d]: name is required", i)
		}
		if r.HealthTimeout < 0 {
			return fmt.Errorf("config[%d]: healthTimeout must not be negative (omit for default)", i)
		}
		key := r.Key()
		if seen[key] {
			return fmt.Errorf("config: duplicate resource %s", key)
		}
		seen[key] = true
		// apply default
		if r.HealthTimeout == 0 {
			cfg.Resources[i].HealthTimeout = Duration(defaultHealthTimeout)
		}
	}
	return nil
}

// validateSlackConfigSyntax checks event key names and template syntax in the
// global Slack config block.  Called from LoadConfig (before playbook is
// available).  Does NOT check the SLACK_TOKEN env var.
func validateSlackConfigSyntax(sc *SlackConfig) error {
	if sc == nil {
		return nil
	}
	for k, ev := range sc.Events {
		if !validSlackEventKeys[k] {
			return fmt.Errorf("slack: unknown event key %q (must be success|failure|error|timeout)", k)
		}
		if ev.Template != "" {
			if _, err := template.New("validate").Funcs(slackTemplateFuncMap).Parse(ev.Template); err != nil {
				return fmt.Errorf("slack_template_parse_error: event=%s error=%w", k, err)
			}
		}
	}
	return nil
}

// validateSlackConfig performs the full fail-fast startup validation of the
// Slack config block and all per-resource playbook overrides.
//
// It checks:
//   - Unknown event keys in overrides → error.
//   - Non-empty override template strings must parse cleanly → error.
//   - If any event is enabled (channel+template non-empty after merge) and
//     SLACK_TOKEN env is empty → error.
//
// Template re-parsing is intentionally lightweight here (startup only).
// notify.BuildConfigs will re-parse and store the compiled templates.
func validateSlackConfig(sc *SlackConfig, overrides []*PlaybookSlackOverride) error {
	// Syntax-only check of the global block (may already have been run from
	// LoadConfig, but it is idempotent and cheap).
	if err := validateSlackConfigSyntax(sc); err != nil {
		return err
	}
	if sc == nil {
		return nil
	}

	// Validate per-resource override keys and template syntax.
	for _, ov := range overrides {
		if ov == nil {
			continue
		}
		for k, ev := range ov.Events {
			if !validSlackEventKeys[k] {
				return fmt.Errorf("slack: unknown event key %q in override (must be success|failure|error|timeout)", k)
			}
			if ev.Template != "" {
				if _, err := template.New("validate").Funcs(slackTemplateFuncMap).Parse(ev.Template); err != nil {
					return fmt.Errorf("slack_template_parse_error: event=%s error=%w", k, err)
				}
			}
		}
	}

	// Token check: if any event is enabled (channel+template after merge) and
	// SLACK_TOKEN is missing, fail fast.
	anyEnabled := false
	globalCh := sc.Channel
	for _, ev := range sc.Events {
		if globalCh != "" && ev.Template != "" {
			anyEnabled = true
			break
		}
	}
	if !anyEnabled {
		for _, ov := range overrides {
			if ov == nil {
				continue
			}
			ch := globalCh
			if ov.Channel != "" {
				ch = ov.Channel
			}
			for _, ev := range ov.Events {
				if ch != "" && ev.Template != "" {
					anyEnabled = true
					break
				}
			}
			if anyEnabled {
				break
			}
		}
	}
	if anyEnabled && os.Getenv("SLACK_TOKEN") == "" {
		return fmt.Errorf("slack_token_missing: SLACK_TOKEN env var is required when Slack notifications are enabled")
	}

	return nil
}

// ---- playbook.yaml ----

// Playbook maps resources to scripts.
type Playbook struct {
	Playbooks []PlaybookEntry `yaml:"playbooks"`
}

// PlaybookEntry pairs a resource with a script specification.
type PlaybookEntry struct {
	Resource      ResourceRef            `yaml:"resource"`
	Container     string                 `yaml:"container,omitempty"`
	ScriptTimeout Duration               `yaml:"scriptTimeout,omitempty"`
	Script        ScriptSpec             `yaml:"script"`
	Slack         *PlaybookSlackOverride `yaml:"slack,omitempty"`
}

// ResourceRef identifies a watched workload.
type ResourceRef struct {
	Kind      string `yaml:"kind"`
	Namespace string `yaml:"namespace"`
	Name      string `yaml:"name"`
}

// Key returns the canonical lookup key.
func (r ResourceRef) Key() string {
	return r.Namespace + "/" + r.Kind + "/" + r.Name
}

// ScriptSpec carries either an inline script or a ConfigMap reference.
type ScriptSpec struct {
	Inline       string           `yaml:"inline,omitempty"`
	ConfigMapRef *ConfigMapKeyRef `yaml:"configMapRef,omitempty"`
}

// ConfigMapKeyRef points to a script stored in a ConfigMap.
type ConfigMapKeyRef struct {
	Name      string `yaml:"name"`
	Key       string `yaml:"key"`
	Namespace string `yaml:"namespace,omitempty"`
}

const defaultScriptTimeout = 10 * time.Minute

// LoadPlaybook reads and validates playbook.yaml from path.  It also
// cross-validates that every playbook entry references a known config resource.
func LoadPlaybook(path string, cfg *Config) (*Playbook, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read playbook: %w", err)
	}
	var pb Playbook
	if err := yaml.Unmarshal(data, &pb); err != nil {
		return nil, fmt.Errorf("parse playbook: %w", err)
	}

	// build lookup of configured resource keys
	configured := map[string]bool{}
	for _, r := range cfg.Resources {
		configured[r.Key()] = true
	}

	seen := map[string]bool{}
	for i := range pb.Playbooks {
		e := &pb.Playbooks[i]
		key := e.Resource.Key()

		if !configured[key] {
			return nil, fmt.Errorf("playbook[%d]: resource %s not found in config", i, key)
		}
		if seen[key] {
			return nil, fmt.Errorf("playbook[%d]: duplicate playbook for resource %s", i, key)
		}
		seen[key] = true

		// exactly one script source
		hasInline := e.Script.Inline != ""
		hasCM := e.Script.ConfigMapRef != nil
		if hasInline == hasCM {
			return nil, fmt.Errorf("playbook[%d] (%s): exactly one of inline/configMapRef required", i, key)
		}

		if e.ScriptTimeout < 0 {
			return nil, fmt.Errorf("playbook[%d]: scriptTimeout must not be negative (omit for default)", i)
		}
		if e.ScriptTimeout == 0 {
			e.ScriptTimeout = Duration(defaultScriptTimeout)
		}

		// default configMapRef namespace to resource namespace
		if hasCM && e.Script.ConfigMapRef.Namespace == "" {
			e.Script.ConfigMapRef.Namespace = e.Resource.Namespace
		}
	}
	// Validate Slack overrides in playbook entries.
	overrides := make([]*PlaybookSlackOverride, 0, len(pb.Playbooks))
	for i := range pb.Playbooks {
		overrides = append(overrides, pb.Playbooks[i].Slack)
	}
	if err := validateSlackConfig(&cfg.Notifications.Slack, overrides); err != nil {
		return nil, err
	}

	return &pb, nil
}

// PlaybookIndex builds a fast key → entry lookup from a validated Playbook.
func PlaybookIndex(pb *Playbook) map[string]*PlaybookEntry {
	idx := make(map[string]*PlaybookEntry, len(pb.Playbooks))
	for i := range pb.Playbooks {
		e := &pb.Playbooks[i]
		idx[e.Resource.Key()] = e
	}
	return idx
}
