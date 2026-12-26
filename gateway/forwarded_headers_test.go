package gateway

import (
	"net/http"
	"testing"

	"github.com/ipfs/boxo/path"
	"github.com/stretchr/testify/require"
)

// TestForwardedHeaders covers issue #1225: a client that can set
// X-Forwarded-Host can otherwise pick which PublicGateways rules apply.
// The default keeps honouring the headers for reverse-proxy deployments.
// Config.DisableForwardedHeaders is the opt-in off switch.
func TestForwardedHeaders(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T, disable bool) (base, rootCID string) {
		t.Helper()
		backend, root := newMockBackend(t, "fixtures.car")
		backend.namesys["/ipns/dnslink.example.com"] = newMockNamesysItem(path.FromCid(root), 0)

		cfg := Config{
			DeserializedResponses:   true,
			AllowCodecConversion:    true,
			NoDNSLink:               false,
			DisableForwardedHeaders: disable,
			PublicGateways: map[string]*PublicGateway{
				"trustless.example.com": {
					Paths:                 []string{"/ipfs"},
					NoDNSLink:             true,
					DeserializedResponses: false,
				},
				"trusted.example.com": {
					Paths:                 []string{"/ipfs", "/ipns"},
					DeserializedResponses: true,
				},
			},
		}
		return newTestServerWithConfig(t, backend, cfg).URL, root.String()
	}

	do := func(t *testing.T, base, method, rawPath, host string, headers map[string]string) *http.Response {
		t.Helper()
		req := mustNewRequest(t, method, base+rawPath, nil)
		if host != "" {
			req.Host = host
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return mustDoWithoutRedirect(t, req)
	}

	t.Run("default honours spoofed X-Forwarded-Host", func(t *testing.T) {
		t.Parallel()
		base, root := newServer(t, false)

		res := do(t, base, http.MethodGet, "/ipfs/"+root+"/subdir/fnord", "trustless.example.com", map[string]string{
			"X-Forwarded-Host": "other.invalid",
		})
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode, "global DeserializedResponses applies when the spoofed host is unknown")

		res = do(t, base, http.MethodGet, "/", "trustless.example.com", map[string]string{
			"X-Forwarded-Host": "dnslink.example.com",
		})
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode, "global NoDNSLink applies when the spoofed host is a DNSLink name")
	})

	t.Run("DisableForwardedHeaders keeps the Host rules", func(t *testing.T) {
		t.Parallel()
		base, root := newServer(t, true)

		res := do(t, base, http.MethodGet, "/ipfs/"+root+"/subdir/fnord", "trustless.example.com", map[string]string{
			"X-Forwarded-Host": "other.invalid",
		})
		defer res.Body.Close()
		require.Equal(t, http.StatusNotAcceptable, res.StatusCode)

		res = do(t, base, http.MethodGet, "/ipfs/"+root+"/?format=car", "trustless.example.com", map[string]string{
			"X-Forwarded-Host": "other.invalid",
		})
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)

		res = do(t, base, http.MethodGet, "/ipns/dnslink.example.com", "trustless.example.com", map[string]string{
			"X-Forwarded-Host": "other.invalid",
		})
		defer res.Body.Close()
		require.Equal(t, http.StatusNotFound, res.StatusCode)

		res = do(t, base, http.MethodGet, "/", "trustless.example.com", map[string]string{
			"X-Forwarded-Host": "dnslink.example.com",
		})
		defer res.Body.Close()
		require.Equal(t, http.StatusNotFound, res.StatusCode)
	})

	t.Run("default still lets a reverse proxy select PublicGateways", func(t *testing.T) {
		t.Parallel()
		backend, root := newMockBackend(t, "fixtures.car")
		ts := newTestServerWithConfig(t, backend, Config{
			DeserializedResponses: false,
			AllowCodecConversion:  true,
			PublicGateways: map[string]*PublicGateway{
				"trusted.example.com": {
					Paths:                 []string{"/ipfs", "/ipns"},
					DeserializedResponses: true,
				},
			},
		})

		req := mustNewRequest(t, http.MethodGet, ts.URL+"/ipfs/"+root.String()+"/subdir/fnord", nil)
		req.Host = "127.0.0.1"
		req.Header.Set("X-Forwarded-Host", "trusted.example.com")
		res := mustDoWithoutRedirect(t, req)
		defer res.Body.Close()
		require.Equal(t, http.StatusOK, res.StatusCode)
	})

	t.Run("DisableForwardedHeaders ignores a proxy-style X-Forwarded-Host", func(t *testing.T) {
		t.Parallel()
		backend, root := newMockBackend(t, "fixtures.car")
		ts := newTestServerWithConfig(t, backend, Config{
			DeserializedResponses:   false,
			AllowCodecConversion:    true,
			DisableForwardedHeaders: true,
			PublicGateways: map[string]*PublicGateway{
				"trusted.example.com": {
					Paths:                 []string{"/ipfs", "/ipns"},
					DeserializedResponses: true,
				},
			},
		})

		req := mustNewRequest(t, http.MethodGet, ts.URL+"/ipfs/"+root.String()+"/subdir/fnord", nil)
		req.Host = "127.0.0.1"
		req.Header.Set("X-Forwarded-Host", "trusted.example.com")
		res := mustDoWithoutRedirect(t, req)
		defer res.Body.Close()
		require.Equal(t, http.StatusNotAcceptable, res.StatusCode)
	})

	t.Run("X-Forwarded-Proto controls subdomain redirects unless disabled", func(t *testing.T) {
		t.Parallel()

		redirect := func(t *testing.T, disable bool) string {
			t.Helper()
			backend, root := newMockBackend(t, "fixtures.car")
			ts := newTestServerWithConfig(t, backend, Config{
				DeserializedResponses:   true,
				DisableForwardedHeaders: disable,
				PublicGateways: map[string]*PublicGateway{
					"subdomain.example.com": {
						Paths:                 []string{"/ipfs", "/ipns"},
						UseSubdomains:         true,
						NoDNSLink:             true,
						DeserializedResponses: true,
					},
				},
			})
			req := mustNewRequest(t, http.MethodGet, ts.URL+"/ipfs/"+root.String(), nil)
			req.Host = "subdomain.example.com"
			req.Header.Set("X-Forwarded-Proto", "https")
			res := mustDoWithoutRedirect(t, req)
			defer res.Body.Close()
			require.Equal(t, http.StatusMovedPermanently, res.StatusCode)
			return res.Header.Get("Location")
		}

		require.Contains(t, redirect(t, false), "https://")
		require.Contains(t, redirect(t, true), "http://")
	})
}
