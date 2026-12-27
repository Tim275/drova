package logger

import (
	"errors"
	"net/url"
	"strings"
)

// Clean removes CR and LF from a user-controlled string before it is logged,
// preventing log injection / forged log lines (CWE-117). Apply to any
// user-controlled value before logging it. (Formerly shared/logsafe.Clean.)
func Clean(s string) string {
	s = strings.ReplaceAll(s, "\n", "")
	s = strings.ReplaceAll(s, "\r", "")
	return s
}

// StripURL drops the URL from a *url.Error, it can carry tokens or passwords.
func StripURL(err error) error {
	var uerr *url.Error
	if !errors.As(err, &uerr) {
		return err
	}
	if uerr.Op == "parse" {
		return errors.New("invalid URL") // the parser quotes parts of the URL
	}
	return uerr.Err
}
