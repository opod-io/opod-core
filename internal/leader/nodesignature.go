package leader

import (
	"errors"
	"net/http"

	"github.com/opod-io/opod-core/internal/auth"
	"github.com/opod-io/opod-core/pkg/nodeapi"
)

// nodeSignatureGate lets a registered worker be known by its signature
// (T10.49). A worker sends its join token once, on register; the leader keeps
// it on the node's row. Every later call carries X-Opod-Auth only, so on a
// plain-HTTP leader the token does not cross the network every few seconds.
//
// A verified signature stands for the token it was made with: the request goes
// on to the key middleware as that key's, which is where a revoked, expired or
// re-scoped token is refused, exactly as if it had been sent.
//
// It covers the calls of a registered worker and no other route: register is
// how the leader learns the token, and the admin routes take a key.
func (s *Server) nodeSignatureGate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signedCall := r.URL.Path == nodeapi.PathHeartbeat || r.URL.Path == nodeapi.PathKVBlocks
		if !signedCall || r.Header.Get(auth.HMACHeader) == "" || extractBearer(r) != "" || auth.ScopeFrom(r.Context()) != "" {
			next.ServeHTTP(w, r)
			return
		}
		var token string
		_, err := auth.VerifyRequest(r, func(id string) (string, error) {
			n, err := s.store.Nodes().Get(r.Context(), id)
			if err != nil {
				return "", err
			}
			if n == nil || n.WorkerToken == "" {
				return "", errors.New("this leader does not know the node; register first")
			}
			token = n.WorkerToken
			return token, nil
		})
		if err != nil {
			// 401 whatever the reason, an unknown node included: the worker
			// registers again, and a dead token is refused there, which is what
			// makes it exit and read its new one (agent.Loop).
			writeJSONError(w, http.StatusUnauthorized, "worker signature not accepted: "+err.Error())
			return
		}
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+token)
		next.ServeHTTP(w, r)
	})
}
