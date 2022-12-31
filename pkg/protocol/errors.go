package protocol

const (
	ErrCodeUnknown         uint32 = 0
	ErrCodeInvalidPayload  uint32 = 100
	ErrCodePublishFailed   uint32 = 101
	ErrCodeSubscribeFailed uint32 = 200
	ErrCodeTopicNotFound   uint32 = 300
	ErrCodeTopicExists     uint32 = 301
	ErrCodeMaxTopics       uint32 = 302
	ErrCodeInvalidTopic    uint32 = 400
	ErrCodeAuthFailed      uint32 = 500
	ErrCodeRateLimit       uint32 = 600
	ErrCodeServerInternal  uint32 = 900
)