package metrics

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

// PrometheusExporter formats metrics in Prometheus text exposition format.
type PrometheusExporter struct {
	mu       sync.RWMutex
	registry *Registry
	prefix   string
}

// NewPrometheusExporter creates a Prometheus metrics exporter.
func NewPrometheusExporter(registry *Registry, prefix string) *PrometheusExporter {
	return &PrometheusExporter{
		registry: registry,
		prefix:   prefix,
	}
}

// Export generates the Prometheus text exposition format output.
func (pe *PrometheusExporter) Export() string {
	snap := pe.registry.Snapshot()
	var b strings.Builder

	pe.exportCounters(&b, snap.Counters)
	pe.exportGauges(&b, snap.Gauges)
	pe.exportHistograms(&b, snap.Histograms)

	return b.String()
}

func (pe *PrometheusExporter) exportCounters(b *strings.Builder, counters map[string]int64) {
	keys := sortedKeys(counters)
	for _, key := range keys {
		name, labels := parseKeyLabels(key)
		metricName := pe.metricName(name)

		fmt.Fprintf(b, "# TYPE %s counter\n", metricName)
		if labels != "" {
			fmt.Fprintf(b, "%s{%s} %d\n", metricName, labels, counters[key])
		} else {
			fmt.Fprintf(b, "%s %d\n", metricName, counters[key])
		}
	}
}

func (pe *PrometheusExporter) exportGauges(b *strings.Builder, gauges map[string]int64) {
	keys := sortedKeysInt64(gauges)
	for _, key := range keys {
		name, labels := parseKeyLabels(key)
		metricName := pe.metricName(name)

		fmt.Fprintf(b, "# TYPE %s gauge\n", metricName)
		if labels != "" {
			fmt.Fprintf(b, "%s{%s} %d\n", metricName, labels, gauges[key])
		} else {
			fmt.Fprintf(b, "%s %d\n", metricName, gauges[key])
		}
	}
}

func (pe *PrometheusExporter) exportHistograms(b *strings.Builder, histograms map[string]HistogramSnapshot) {
	keys := sortedKeysHist(histograms)
	for _, key := range keys {
		h := histograms[key]
		name, labels := parseKeyLabels(key)
		metricName := pe.metricName(name)

		fmt.Fprintf(b, "# TYPE %s summary\n", metricName)
		suffix := ""
		if labels != "" {
			suffix = "{" + labels + "}"
		}
		fmt.Fprintf(b, "%s_count%s %d\n", metricName, suffix, h.Count)
		fmt.Fprintf(b, "%s_sum%s %.6f\n", metricName, suffix, h.Sum)
		if h.Count > 0 {
			fmt.Fprintf(b, "%s_min%s %.6f\n", metricName, suffix, h.Min)
			fmt.Fprintf(b, "%s_max%s %.6f\n", metricName, suffix, h.Max)
			fmt.Fprintf(b, "%s_avg%s %.6f\n", metricName, suffix, h.Mean)
		}
	}
}

func (pe *PrometheusExporter) metricName(name string) string {
	if pe.prefix == "" {
		return sanitizeName(name)
	}
	return sanitizeName(pe.prefix) + "_" + sanitizeName(name)
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, c := range s {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteRune(c)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}

func parseKeyLabels(key string) (string, string) {
	parts := strings.SplitN(key, "|", 2)
	if len(parts) == 1 {
		return parts[0], ""
	}

	name := parts[0]
	labelParts := strings.Split(parts[1], "|")
	var labels []string
	for _, lp := range labelParts {
		kv := strings.SplitN(lp, "=", 2)
		if len(kv) == 2 {
			labels = append(labels, fmt.Sprintf("%s=\"%s\"", kv[0], kv[1]))
		}
	}
	return name, strings.Join(labels, ",")
}

func sortedKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sortedKeysInt64(m map[string]int64) []string {
	return sortedKeys(m)
}

func sortedKeysHist(m map[string]HistogramSnapshot) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}