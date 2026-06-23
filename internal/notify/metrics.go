package notify

import "github.com/prometheus/client_golang/prometheus"

const nsPrefix = "deploy_observer"

var (
	slackNotificationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: nsPrefix,
		Name:      "slack_notifications_total",
		Help:      "Total Slack notification attempts by event type and result.",
	}, []string{"event", "result"})

	slackSendDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: nsPrefix,
		Name:      "slack_send_duration_seconds",
		Help:      "Full dispatch duration (including retries) for Slack sends.",
		Buckets:   []float64{0.1, 0.5, 1, 5, 10, 15, 30, 35},
	}, []string{"event", "result"})
)

func init() {
	prometheus.MustRegister(slackNotificationsTotal, slackSendDuration)
}

// Register registers the notify metrics on a custom registry.
// Use this in tests to avoid double-registration with the default registry.
func Register(reg *prometheus.Registry) {
	reg.MustRegister(slackNotificationsTotal, slackSendDuration)
}
