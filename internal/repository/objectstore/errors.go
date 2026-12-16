package objectstore

import "errors"

// ErrPermanent and ErrCleanupFailed are the two neutral markers every
// repository implementation (S3, GCS, memstore) attaches to its own
// classified failures before returning them through ObjectRepository.
// Nothing outside this package ever inspects a provider SDK type, HTTP
// status, or error string to make a retry decision: it inspects only
// these two sentinels (via errors.Is) and the standard library's own
// context.Canceled/context.DeadlineExceeded.
//
// ErrPermanent marks a failure no retry can ever fix (access denied, a
// missing bucket, a malformed request, too many multipart parts).
// ErrCleanupFailed marks only a failed best-effort cleanup operation (a
// denied or stalled multipart abort) - never the transfer failure that
// triggered that cleanup attempt in the first place. A caller's retry
// decision depends on the transfer failure alone; see TransferErrorView.
var (
	ErrPermanent     = errors.New("object repository: permanent failure")
	ErrCleanupFailed = errors.New("object repository: cleanup failed")
)

// PermanentError wraps cause as a permanent failure: errors.Is(err,
// ErrPermanent) succeeds, and so does errors.Is/errors.As for cause
// itself, through Unwrap.
type PermanentError struct{ cause error }

func (e *PermanentError) Error() string        { return e.cause.Error() }
func (e *PermanentError) Unwrap() error        { return e.cause }
func (e *PermanentError) Is(target error) bool { return target == ErrPermanent }

// MarkPermanent wraps err as a permanent failure (see PermanentError), or
// returns nil unchanged.
func MarkPermanent(err error) error {
	if err == nil {
		return nil
	}
	return &PermanentError{cause: err}
}

// CleanupError wraps cause as a failed best-effort cleanup operation: see
// ErrCleanupFailed. errors.Is(err, ErrCleanupFailed) succeeds, and so does
// errors.Is/errors.As for cause itself, through Unwrap.
type CleanupError struct{ cause error }

func (e *CleanupError) Error() string        { return "cleanup failed: " + e.cause.Error() }
func (e *CleanupError) Unwrap() error        { return e.cause }
func (e *CleanupError) Is(target error) bool { return target == ErrCleanupFailed }

// MarkCleanupFailed wraps err as a failed cleanup operation (see
// CleanupError), or returns nil unchanged.
func MarkCleanupFailed(err error) error {
	if err == nil {
		return nil
	}
	return &CleanupError{cause: err}
}

// TransferErrorView returns a derived view of err with every *CleanupError
// node, and everything beneath it, excluded - for classifying only the
// transfer side of an error that may also carry a failed-cleanup branch
// (e.g. a transfer failure errors.Join'd with a denied multipart abort).
// Only a direct *CleanupError node is pruned: a parent that merely
// recursively contains one (e.g. errors.Is(parent, ErrCleanupFailed)
// would succeed) is never itself excluded, so a transfer sibling under the
// same join, or a marker on a wrapper above the join, survives. The
// original err is never modified or reconstructed exactly - this is an
// ephemeral value for inspection (errors.Is/errors.As against the result),
// not a replacement for the error actually returned to callers.
//
// Call this before testing for ErrPermanent, context.Canceled, or
// ErrUploadBodyStalled, so a cleanup failure's own markers (which may
// include cancellation or even ErrPermanent, if the cleanup backend
// happened to deny the request the same way) never influence a transfer
// retry decision.
func TransferErrorView(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := err.(*CleanupError); ok {
		return nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		branches := j.Unwrap()
		kept := make([]error, 0, len(branches))
		for _, b := range branches {
			if f := TransferErrorView(b); f != nil {
				kept = append(kept, f)
			}
		}
		switch len(kept) {
		case 0:
			return nil
		case 1:
			return kept[0]
		default:
			return errors.Join(kept...)
		}
	}
	if w, ok := err.(interface{ Unwrap() error }); ok {
		inner := w.Unwrap()
		filtered := TransferErrorView(inner)
		if filtered == inner {
			return err
		}
		if _, ok := err.(*PermanentError); ok {
			if filtered == nil {
				return nil
			}
			return &PermanentError{cause: filtered}
		}
		return filtered
	}
	return err
}

// AnyTransferNode reports whether any node of err's tree, excluding
// every *CleanupError subtree (the same pruning rule as
// TransferErrorView), satisfies match. It walks and tests each node
// directly - the original wrapper values, never a reconstructed
// substitute - so a caller can test for its own provider-specific
// wrapper type (e.g. with a plain type assertion) without that type's
// identity being lost the way it would be if some sibling of an
// unrelated wrapper got pruned and the wrapper itself had to be
// reconstructed generically. match must not call errors.As/errors.Is
// with a target that could itself match something inside a cleanup
// branch of a deeper, not-yet-visited node; AnyTransferNode already
// excludes those branches as it walks, so match only ever needs to
// test the single node it is given.
func AnyTransferNode(err error, match func(error) bool) bool {
	if err == nil {
		return false
	}
	if _, ok := err.(*CleanupError); ok {
		return false
	}
	if match(err) {
		return true
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		for _, b := range j.Unwrap() {
			if AnyTransferNode(b, match) {
				return true
			}
		}
		return false
	}
	if w, ok := err.(interface{ Unwrap() error }); ok {
		return AnyTransferNode(w.Unwrap(), match)
	}
	return false
}
