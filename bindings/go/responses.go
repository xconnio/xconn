package xconn

import (
	"context"
	"fmt"
	"strings"
)

type SendProgress func(args []any, kwargs map[string]any) error

type Error struct {
	URI    string
	Args   []any
	Kwargs map[string]any
}

func (e *Error) Error() string {
	errStr := e.URI
	if e.Args != nil {
		args := make([]string, len(e.Args))

		for i, arg := range e.Args {
			args[i] = fmt.Sprintf("%v", arg)
		}

		errStr += ": " + strings.Join(args, ", ")
	}

	if e.Kwargs != nil {
		kwargs := make([]string, len(e.Kwargs))

		for key, value := range e.Kwargs {
			kwargs = append(kwargs, fmt.Sprintf("%s=%v", key, value))
		}

		errStr += ": " + strings.Join(kwargs, ", ")
	}

	return errStr
}

type GoodBye struct {
	Details map[string]any
	Reason  string
}

type RegisterResponse struct {
	registration *registration
	Err          error
}

// ID returns the registration's ID, or 0 if registering failed.
func (r RegisterResponse) ID() int64 {
	if r.registration == nil {
		return 0
	}

	return r.registration.ID
}

func (r RegisterResponse) Unregister() error {
	return r.UnregisterContext(context.Background())
}

func (r RegisterResponse) UnregisterContext(ctx context.Context) error {
	if r.registration == nil {
		return fmt.Errorf("empty registration")
	}

	return r.registration.UnregisterContext(ctx)
}

type SubscribeResponse struct {
	subscription *subscription
	Err          error
}

// ID returns the subscription's ID, or 0 if subscribing failed.
func (r SubscribeResponse) ID() int64 {
	if r.subscription == nil {
		return 0
	}

	return r.subscription.ID
}

func (r SubscribeResponse) Unsubscribe() error {
	return r.UnsubscribeContext(context.Background())
}

func (r SubscribeResponse) UnsubscribeContext(ctx context.Context) error {
	if r.subscription == nil {
		return fmt.Errorf("empty subscription")
	}

	return r.subscription.UnsubscribeContext(ctx)
}

type PublishResponse struct {
	Err error
}
