package engine

import "net/http"

// 			Application
// Implements Identity interface
//
// we don't own the application's identity mechanism. The application does.
// ex:
//
// Application	How it identifies a user
// App A			JWT claims
// App B			API key
// App C		User ID from session

type Identity interface {
	Identify(c *http.Request) (string, error)
}
