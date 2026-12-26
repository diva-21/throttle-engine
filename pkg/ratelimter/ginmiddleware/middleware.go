package ginmiddleware

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/engine"
	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
	"github.com/gin-gonic/gin"
)

type Middleware struct {
	engine   *engine.Engine  // performs rate limiting.
	identity engine.Identity // supplied by the application to identify users.
}

func New(
	limiter *engine.Engine,
	identity engine.Identity,
) (*Middleware, error) {

	if limiter == nil {
		return nil, errors.New("rate limiter engine cannot be nil")
	}

	if identity == nil {
		return nil, errors.New("identity provider cannot be nil")
	}

	return &Middleware{
		engine:   limiter,
		identity: identity,
	}, nil
}
func (m *Middleware) Handler() gin.HandlerFunc {
	return func(c *gin.Context) {

		// for engine, we need the identity and the api identifier;
		// we need to extract them first

		// extract identity using the application's implementation.
		identity, err := m.identity.Identify(c.Request)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
				"error": "unable to identify user",
			})
			return
		}

		// get the normalized route.
		route := c.FullPath()
		if route == "" {
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{
				"error": "unable to identify API route",
			})
			return
		}

		// build API identifier.
		api := engine.APIIdentifier{
			Method: c.Request.Method,
			Route:  route,
		}

		// execute rate limiting.
		result, err := m.engine.Allow(
			c.Request.Context(),
			identity,
			api,
		)
		if err != nil {
			if errors.Is(err, engine.ErrRedisUnavailable) {
				// fail open case: when redis is unavailable, allow the request.
				// errors like redis connection refused , redis timeouts
				c.Next()
				return
			}
			c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{
				"error": "rate limiter execution failed",
			})
			return
		}

		// adding rate limit remaining in the headers
		remaining := result.RemainingTokenUnits / int64(tokenbucket.TokenScale)
		c.Header("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))

		// reject requests that exceed the limit.
		if !result.Allowed {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "rate limit exceeded",
			})
			return
		}

		// lastly allow the request to continue.
		c.Next()
	}
}
