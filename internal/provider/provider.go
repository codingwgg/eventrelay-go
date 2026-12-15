package provider

import (
	"context"
	"net/http"

	"github.com/codingwgg/eventrelay-go/internal/event"
)

type Provider interface {
	VerifyAndParse(ctx context.Context, headers http.Header, rawBody []byte) (event.IncomingEvent, error)
}

type Error struct {
	Class string
	Err   error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

const (
	ErrorValidation = "validation"
	ErrorSignature  = "signature"
)
