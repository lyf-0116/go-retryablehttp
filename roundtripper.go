// Copyright IBM Corp. 2015, 2025
// SPDX-License-Identifier: MPL-2.0

package retryablehttp

import (
	"errors"
	"net/http"
	"net/url"
	"sync"
)

// RoundTripper implements the http.RoundTripper interface, using a retrying
// HTTP client to execute requests.
//
// It is important to note that retryablehttp doesn't always act exactly as a
// RoundTripper should. This is highly dependent on the retryable client's
// configuration.
type RoundTripper struct {
	// The client to use during requests. If nil, the default retryablehttp
	// client and settings will be used.
	Client *Client

	// once ensures that the logic to initialize the default client runs at
	// most once, in a single thread.
	once sync.Once
}

// init initializes the underlying retryable client.
func (rt *RoundTripper) init() {
	if rt.Client == nil {
		rt.Client = NewClient()
	}
}

// RoundTrip satisfies the http.RoundTripper interface.
func (rt *RoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.once.Do(rt.init)

	// Convert the request to be retryable. Prefer GetBody when it is
	// available so the original body is never buffered into memory here.
	// FromRequest reads the entire req.Body via io.ReadAll and never closes
	// it, which hangs streaming/pipe-backed bodies. Requests produced by
	// net/http (and by this package's own Request.SetBody) populate GetBody
	// whenever the body can be replayed.
	var retryableReq *Request
	if req.GetBody != nil {
		retryableReq = &Request{Request: req}
	} else {
		var err error
		retryableReq, err = FromRequest(req)
		if err != nil {
			return nil, err
		}
	}

	// RoundTripper contract: Close the request body once the underlying
	// transport is done with it so streaming uploads can complete. The
	// retryable client replays the body independently via GetBody.
	if req.Body != nil {
		defer req.Body.Close()
	}

	// Execute the request.
	resp, err := rt.Client.Do(retryableReq)
	// If we got an error returned by standard library's `Do` method, unwrap it
	// otherwise we will wind up erroneously re-nesting the error.
	if _, ok := err.(*url.Error); ok {
		return resp, errors.Unwrap(err)
	}

	return resp, err
}
