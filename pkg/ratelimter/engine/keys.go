package engine

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
)

const (
	redisKeyPrefix  = "ratelimiter"
	redisKeyVersion = "v1"
)

// key = IDENTITY + API IDENTIFIER =   Identity + HTTP Method + Normalized Route
// user:101 + GET + /api/users/:id => hash
//

func generateHash(identity string, api APIIdentifier) (string, error) {

	// not modifying identity; choice is left for the end usage
	if identity == "" || strings.TrimSpace(identity) == "" {
		return "", errors.New("identity cannot be empty")
	}
	// validate HTTP method
	api.Method = strings.ToUpper(strings.TrimSpace(api.Method))
	if api.Method == "" {
		return "", errors.New("HTTP method cannot be empty")
	}

	// validate API route
	api.Route = strings.TrimSpace(api.Route)
	if api.Route == "" {
		return "", errors.New("API route cannot be empty")
	}

	raw := fmt.Sprintf(
		"%d:%s|%d:%s|%d:%s",
		len(identity), identity,
		len(api.Method), api.Method,
		len(api.Route), api.Route,
	)

	hash := sha256.Sum256([]byte(raw))

	return fmt.Sprintf("%x", hash), nil
}

func BucketKey(identity string, api APIIdentifier) (string, error) {

	hash, err := generateHash(identity, api)
	if err != nil {
		return "", err
	}

	// Token bucket state :=	ratelimiter:v1:<hash>
	return fmt.Sprintf("%s:%s:%s", redisKeyPrefix, redisKeyVersion, hash), nil
}

func PolicyKey(identity string, api APIIdentifier) (string, error) {
	hash, err := generateHash(identity, api)
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%s:policy:%s:%s", redisKeyPrefix, redisKeyVersion, hash), nil
}
