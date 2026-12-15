package tide

import "github.com/luminyra/errs"

// Errors returned by this package. Compare them with [errors.Is]; returned
// errors wrap them with the kind, the process ID and the event. Every error
// carries an errs.Code, such as TIDE_NOT_FOUND.
//
// A call that is refused because of the process's state, [ErrDuplicate],
// [ErrFinished], [ErrTransition], [ErrStaleLease], [ErrLeased] and
// [ErrConflict], also returns the process as it is now, so the caller can
// show the outcome that won.
var (
	// ErrNotFound reports that no process has the ID or key.
	ErrNotFound = errs.Sentinel("tide: process not found", errs.Code.Attr("TIDE_NOT_FOUND"))

	// ErrDuplicate reports a request that already took effect: Start with a
	// key that a process of the kind already has, an event that was the last
	// one applied, or a claim by the owner that already holds the lease.
	// Nothing changed; treat it as success.
	ErrDuplicate = errs.Sentinel("tide: already applied", errs.Code.Attr("TIDE_DUPLICATE"))

	// ErrFinished reports an event for a process that another event has
	// already ended, such as a decision after the deadline expired it or a
	// result after it was canceled. A finished process never changes again.
	ErrFinished = errs.Sentinel("tide: process has finished", errs.Code.Attr("TIDE_FINISHED"))

	// ErrTransition reports an event that the process's state does not allow.
	ErrTransition = errs.Sentinel("tide: event not allowed in this state", errs.Code.Attr("TIDE_TRANSITION"))

	// ErrConflict reports a version that is not the process's current one,
	// given in Change.Version, or a concurrent write that won.
	ErrConflict = errs.Sentinel("tide: version conflict", errs.Code.Attr("TIDE_CONFLICT"))

	// ErrStaleLease reports a lease that is no longer the process's current
	// one: a heartbeat, report or result from an executor whose lease expired
	// and was taken over, or from an earlier attempt.
	ErrStaleLease = errs.Sentinel("tide: stale lease", errs.Code.Attr("TIDE_STALE_LEASE"))

	// ErrLeased reports a claim of a process whose lease another owner still
	// holds.
	ErrLeased = errs.Sentinel("tide: lease held by another owner", errs.Code.Attr("TIDE_LEASED"))

	// ErrNoWork reports that ClaimNext found no process to claim.
	ErrNoWork = errs.Sentinel("tide: nothing to claim", errs.Code.Attr("TIDE_NO_WORK"))

	// ErrInvalid reports an invalid Spec, configuration or argument.
	ErrInvalid = errs.Sentinel("tide: invalid input", errs.Code.Attr("TIDE_INVALID"))
)
