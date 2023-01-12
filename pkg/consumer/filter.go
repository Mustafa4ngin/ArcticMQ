package consumer

import (
	"strings"

	"github.com/Mustafa4ngin/ArcticMQ/pkg/message"
)

// Filter defines an interface for filtering messages during delivery.
type Filter interface {
	Match(msg *message.Message) bool
	Description() string
}

// HeaderFilter matches messages containing a specific header key-value pair.
type HeaderFilter struct {
	Key   string
	Value string
}

func NewHeaderFilter(key, value string) *HeaderFilter {
	return &HeaderFilter{Key: key, Value: value}
}

func (f *HeaderFilter) Match(msg *message.Message) bool {
	v, ok := msg.GetHeader(f.Key)
	if !ok {
		return false
	}
	return v == f.Value
}

func (f *HeaderFilter) Description() string {
	return "header:" + f.Key + "=" + f.Value
}

// HeaderExistsFilter matches messages that have a specific header key (any value).
type HeaderExistsFilter struct {
	Key string
}

func NewHeaderExistsFilter(key string) *HeaderExistsFilter {
	return &HeaderExistsFilter{Key: key}
}

func (f *HeaderExistsFilter) Match(msg *message.Message) bool {
	_, ok := msg.GetHeader(f.Key)
	return ok
}

func (f *HeaderExistsFilter) Description() string {
	return "header-exists:" + f.Key
}

// PriorityFilter matches messages with priority >= a minimum threshold.
type PriorityFilter struct {
	MinPriority message.Priority
}

func NewPriorityFilter(minPrio message.Priority) *PriorityFilter {
	return &PriorityFilter{MinPriority: minPrio}
}

func (f *PriorityFilter) Match(msg *message.Message) bool {
	return msg.Priority >= f.MinPriority
}

func (f *PriorityFilter) Description() string {
	return "priority>=threshold"
}

// TopicPrefixFilter matches messages whose topic starts with a given prefix.
type TopicPrefixFilter struct {
	Prefix string
}

func NewTopicPrefixFilter(prefix string) *TopicPrefixFilter {
	return &TopicPrefixFilter{Prefix: prefix}
}

func (f *TopicPrefixFilter) Match(msg *message.Message) bool {
	return strings.HasPrefix(msg.Topic, f.Prefix)
}

func (f *TopicPrefixFilter) Description() string {
	return "topic-prefix:" + f.Prefix
}

// CompositeFilter combines multiple filters with AND logic.
type CompositeFilter struct {
	Filters []Filter
}

func NewCompositeFilter(filters ...Filter) *CompositeFilter {
	return &CompositeFilter{Filters: filters}
}

func (f *CompositeFilter) Match(msg *message.Message) bool {
	for _, filter := range f.Filters {
		if !filter.Match(msg) {
			return false
		}
	}
	return true
}

func (f *CompositeFilter) Description() string {
	parts := make([]string, len(f.Filters))
	for i, filter := range f.Filters {
		parts[i] = filter.Description()
	}
	return "composite(" + strings.Join(parts, " AND ") + ")"
}

// OrFilter combines multiple filters with OR logic.
type OrFilter struct {
	Filters []Filter
}

func NewOrFilter(filters ...Filter) *OrFilter {
	return &OrFilter{Filters: filters}
}

func (f *OrFilter) Match(msg *message.Message) bool {
	for _, filter := range f.Filters {
		if filter.Match(msg) {
			return true
		}
	}
	return len(f.Filters) == 0
}

func (f *OrFilter) Description() string {
	parts := make([]string, len(f.Filters))
	for i, filter := range f.Filters {
		parts[i] = filter.Description()
	}
	return "or(" + strings.Join(parts, " OR ") + ")"
}

// NotFilter negates a filter.
type NotFilter struct {
	Inner Filter
}

func NewNotFilter(inner Filter) *NotFilter {
	return &NotFilter{Inner: inner}
}

func (f *NotFilter) Match(msg *message.Message) bool {
	return !f.Inner.Match(msg)
}

func (f *NotFilter) Description() string {
	return "not(" + f.Inner.Description() + ")"
}