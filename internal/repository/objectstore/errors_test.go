package objectstore

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// myErr is a minimal wrapper type distinguishable via errors.As, used to
// check that wrapping with MarkPermanent/MarkCleanupFailed preserves both
// a wrapped type's identity and its own cause.
type myErr struct{ cause error }

func (e *myErr) Error() string { return "myErr: " + e.cause.Error() }
func (e *myErr) Unwrap() error { return e.cause }

// TestRepositoryErrorMarkersPreserveCauses covers "Error annotation
// preserves callers' diagnostics": wrapping with MarkPermanent or
// MarkCleanupFailed, including repeated wrapping, must still let callers
// match the original cause with errors.Is and its type with errors.As,
// and nil must stay nil.
func TestRepositoryErrorMarkersPreserveCauses(t *testing.T) {
	if err := MarkPermanent(nil); err != nil {
		t.Errorf("MarkPermanent(nil) = %v, want nil", err)
	}
	if err := MarkCleanupFailed(nil); err != nil {
		t.Errorf("MarkCleanupFailed(nil) = %v, want nil", err)
	}

	cause := errors.New("boom")
	permanent := MarkPermanent(cause)
	if !errors.Is(permanent, ErrPermanent) {
		t.Errorf("errors.Is(MarkPermanent(cause), ErrPermanent) = false, want true")
	}
	if !errors.Is(permanent, cause) {
		t.Errorf("errors.Is(MarkPermanent(cause), cause) = false, want true")
	}

	cleanup := MarkCleanupFailed(cause)
	if !errors.Is(cleanup, ErrCleanupFailed) {
		t.Errorf("errors.Is(MarkCleanupFailed(cause), ErrCleanupFailed) = false, want true")
	}
	if !errors.Is(cleanup, cause) {
		t.Errorf("errors.Is(MarkCleanupFailed(cause), cause) = false, want true")
	}

	// Repeated wrapping must not obscure the original cause.
	wrapped := fmt.Errorf("context: %w", &myErr{cause})
	twice := MarkPermanent(MarkCleanupFailed(wrapped))
	if !errors.Is(twice, ErrPermanent) || !errors.Is(twice, ErrCleanupFailed) {
		t.Errorf("repeated wrapping lost a marker: %v", twice)
	}
	var target *myErr
	if !errors.As(twice, &target) {
		t.Errorf("errors.As through repeated wrapping failed to find %T", wrapped)
	}
	if !errors.Is(twice, cause) {
		t.Errorf("repeated wrapping lost the original cause")
	}
}

// TestTransferErrorWalkSkipsOnlyCleanupBranches covers "Cleanup traversal
// retains transfer siblings": TransferErrorView must exclude only the
// exact *CleanupError subtree, in both join orders, through repeated
// wrapping, and for a cleanup-only tree, while leaving the original
// error (which this test also checks) untouched.
func TestTransferErrorWalkSkipsOnlyCleanupBranches(t *testing.T) {
	if view := TransferErrorView(nil); view != nil {
		t.Errorf("TransferErrorView(nil) = %v, want nil", view)
	}

	transferCause := errors.New("transfer failed")
	cleanupCause := errors.New("abort denied")

	t.Run("cleanup-only tree", func(t *testing.T) {
		err := MarkCleanupFailed(cleanupCause)
		if view := TransferErrorView(err); view != nil {
			t.Errorf("TransferErrorView(cleanup-only) = %v, want nil", view)
		}
	})

	t.Run("join order: transfer, cleanup", func(t *testing.T) {
		original := errors.Join(transferCause, MarkCleanupFailed(cleanupCause))
		view := TransferErrorView(original)
		if !errors.Is(view, transferCause) {
			t.Errorf("view lost the transfer cause: %v", view)
		}
		if errors.Is(view, ErrCleanupFailed) || errors.Is(view, cleanupCause) {
			t.Errorf("view retained the cleanup branch: %v", view)
		}
		// The original, returned error must remain intact.
		if !errors.Is(original, ErrCleanupFailed) || !errors.Is(original, transferCause) {
			t.Errorf("original error tree was mutated: %v", original)
		}
	})

	t.Run("join order: cleanup, transfer", func(t *testing.T) {
		original := errors.Join(MarkCleanupFailed(cleanupCause), transferCause)
		view := TransferErrorView(original)
		if !errors.Is(view, transferCause) {
			t.Errorf("view lost the transfer cause: %v", view)
		}
		if errors.Is(view, ErrCleanupFailed) {
			t.Errorf("view retained the cleanup branch: %v", view)
		}
	})

	t.Run("wrapper above the join preserves its own marker", func(t *testing.T) {
		joined := errors.Join(MarkPermanent(transferCause), MarkCleanupFailed(cleanupCause))
		wrapped := fmt.Errorf("shard 0: bucket %q: %w", "b", joined)
		view := TransferErrorView(wrapped)
		if !errors.Is(view, ErrPermanent) {
			t.Errorf("view lost the permanent marker above the join: %v", view)
		}
		if !errors.Is(view, transferCause) {
			t.Errorf("view lost the transfer cause: %v", view)
		}
		if errors.Is(view, ErrCleanupFailed) {
			t.Errorf("view retained the cleanup branch: %v", view)
		}
	})

	t.Run("permanent marker directly above a join", func(t *testing.T) {
		// Unlike "wrapper above the join preserves its own marker"
		// (where the marker sits on one branch, inside the join, with
		// a plain wrapper above it), the permanent marker here wraps
		// the join itself directly - the shape a repository's
		// returned error actually takes when the SDK wraps
		// errors.Join(abortErr, transferErr) in its own single-cause
		// type and classification then marks the whole thing
		// permanent (see TestS3TransferViewStaysPermanentThroughDeniedAbort).
		err := MarkPermanent(errors.Join(transferCause, MarkCleanupFailed(cleanupCause)))
		view := TransferErrorView(err)
		if !errors.Is(view, ErrPermanent) {
			t.Errorf("view lost the permanent marker directly above the join: %v", view)
		}
		if !errors.Is(view, transferCause) {
			t.Errorf("view lost the transfer cause: %v", view)
		}
		if errors.Is(view, ErrCleanupFailed) {
			t.Errorf("view retained the cleanup branch: %v", view)
		}
	})

	t.Run("permanent wrapper directly around a cleanup-only cause", func(t *testing.T) {
		// Synthetic: a permanent marker whose entire cause is a cleanup
		// failure. The permanent marker's own branch still disappears
		// once nothing non-cleanup remains beneath it.
		err := MarkPermanent(MarkCleanupFailed(cleanupCause))
		if view := TransferErrorView(err); view != nil {
			t.Errorf("TransferErrorView = %v, want nil", view)
		}
	})

	t.Run("nested context cancellation beneath a join", func(t *testing.T) {
		original := errors.Join(fmt.Errorf("op: %w", context.Canceled), MarkCleanupFailed(cleanupCause))
		view := TransferErrorView(original)
		if !errors.Is(view, context.Canceled) {
			t.Errorf("view lost context.Canceled: %v", view)
		}
		if errors.Is(view, ErrCleanupFailed) {
			t.Errorf("view retained the cleanup branch: %v", view)
		}
	})
}
