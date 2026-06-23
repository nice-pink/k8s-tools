package notify

import (
	"fmt"
	"text/template"
	"time"

	"github.com/nice-pink/deploy-observer/internal/config"
)

// ResolvedConfig is the merged, compiled per-(resource,event) configuration.
type ResolvedConfig struct {
	Channel     string
	Template    *template.Template
	MinInterval time.Duration
}

// validEventKeys is the set of supported notification event names.
var validEventKeys = map[string]EventType{
	"success": EventSuccess,
	"failure": EventFailure,
	"error":   EventError,
	"timeout": EventTimeout,
}

// BuildConfigs iterates cfg.Resources (not playbooks) so resources without a
// playbook entry still inherit global Slack config.
//
// Key = "namespace/kind/name" (matches ResourceConfig.Key()).
// Returns an error if any template fails to parse or an unknown event key is
// found.
func BuildConfigs(
	global config.SlackConfig,
	pbIndex map[string]*config.PlaybookEntry,
	resources []config.ResourceConfig,
) (map[string]map[EventType]*ResolvedConfig, error) {
	out := make(map[string]map[EventType]*ResolvedConfig)

	for _, r := range resources {
		key := r.Key()
		pb, hasPB := pbIndex[key]

		evMap := make(map[EventType]*ResolvedConfig)

		for evKey, et := range validEventKeys {
			// Determine channel: override wins, else global.
			channel := global.Channel
			if hasPB && pb.Slack != nil && pb.Slack.Channel != "" {
				channel = pb.Slack.Channel
			}

			// Determine template string: override wins, else global.
			templateStr := ""
			if gEvCfg, ok := global.Events[evKey]; ok {
				templateStr = gEvCfg.Template
			}
			if hasPB && pb.Slack != nil {
				if ovEvCfg, ok := pb.Slack.Events[evKey]; ok {
					// explicit override (even empty string disables)
					templateStr = ovEvCfg.Template
				}
			}

			// An event is enabled only if both channel and template are non-empty.
			if channel == "" || templateStr == "" {
				continue
			}

			tmpl, err := parseTemplate(fmt.Sprintf("%s-%s", key, evKey), templateStr)
			if err != nil {
				return nil, fmt.Errorf("slack template parse error (event=%s, resource=%s): %w", evKey, key, err)
			}

			evMap[et] = &ResolvedConfig{
				Channel:     channel,
				Template:    tmpl,
				MinInterval: time.Duration(global.MinInterval),
			}
		}

		if len(evMap) > 0 {
			out[key] = evMap
		}
	}

	return out, nil
}
