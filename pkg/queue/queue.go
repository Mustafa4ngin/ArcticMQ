package queue

import "github.com/Mustafa4ngin/ArcticMQ/pkg/message"

type Queue interface {
	Enqueue(msg *message.Message) bool
	Dequeue() *message.Message
	Peek() *message.Message
	Len() int
	IsEmpty() bool
}