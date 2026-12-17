package rowerr

import (
	"context"
	"errors"
	"testing"
)

func TestNew(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("sentinel failure")

	tests := []struct {
		name    string
		ctx     context.Context
		err     error
		wantErr error
	}{
		{name: "returns exact sentinel error", ctx: context.Background(), err: sentinel, wantErr: sentinel},
		{name: "nil context handled safely", ctx: nil, err: sentinel, wantErr: sentinel},
		{name: "nil error falls back to errFallback", ctx: context.Background(), err: nil, wantErr: errFallback},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var dst string
			err := New(tc.ctx, tc.err).Scan(&dst)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Scan() = %v, want %v", err, tc.wantErr)
			}
		})
	}
}
