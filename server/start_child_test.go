package server

import (
	"context"
	"errors"
	"testing"
)

func TestStartChildCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	d := ChildExtension{Name: "test.child", Start: func(context.Context, func(string)) (ChildProcess, error) {
		called = true
		return nil, errors.New("Start を呼びました")
	}}
	if _, err := startChild(ctx, d, nil, nil, func(string) {}); !errors.Is(err, context.Canceled) || called {
		t.Errorf("startChild の error が %v, Start の呼び出しが %t でした. 期待値は Canceled, false です", err, called)
	}
}
