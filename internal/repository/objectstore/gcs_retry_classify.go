package objectstore

import (
	"errors"
	"net/http"

	"google.golang.org/api/googleapi"
)

// classifyGCSError marks err permanent (see MarkPermanent) if it wraps a
// *googleapi.Error whose HTTP status is 4xx, other than 408 (request
// timeout) or 429 (too many requests). Unknown or network failures, and
// 408/429/5xx responses, are left unmarked for default retry. nil is
// returned unchanged.
func classifyGCSError(err error) error {
	if err == nil {
		return nil
	}
	if isPermanentGCS(err) {
		return MarkPermanent(err)
	}
	return err
}

func isPermanentGCS(err error) bool {
	var gErr *googleapi.Error
	if !errors.As(err, &gErr) {
		return false
	}
	switch gErr.Code {
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return gErr.Code >= 400 && gErr.Code < 500
}
