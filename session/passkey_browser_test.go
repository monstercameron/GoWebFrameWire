//go:build !js || !wasm

package session

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/auth"
)

type browserCredential struct {
	ID                string `json:"id"`
	RawID             string `json:"rawId"`
	ClientDataJSON    string `json:"clientDataJSON"`
	AttestationObject string `json:"attestationObject"`
	AuthenticatorData string `json:"authenticatorData"`
	Signature         string `json:"signature"`
	UserHandle        string `json:"userHandle"`
}

func TestWerksPasskeyRegistrationAndSignInInChromium(t *testing.T) {
	playwright := os.Getenv("PLAYWRIGHT_MODULE")
	chromium := os.Getenv("CHROMIUM_PATH")
	if playwright == "" || chromium == "" {
		t.Skip("PLAYWRIGHT_MODULE and CHROMIUM_PATH are required for virtual-authenticator browser coverage")
	}
	if _, err := os.Stat(playwright); err != nil {
		t.Fatalf("Playwright module: %v", err)
	}
	if _, err := os.Stat(chromium); err != nil {
		t.Fatalf("Chromium executable: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	origin := fmt.Sprintf("http://localhost:%d", port)
	app := newPasskeyTestApp(origin)
	server := httptest.NewUnstartedServer(app)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)

	const browserScript = `
import { pathToFileURL } from 'node:url';
const { chromium } = await import(pathToFileURL(process.env.PLAYWRIGHT_MODULE).href);
const browser = await chromium.launch({headless: true, executablePath: process.env.CHROMIUM_PATH});
try {
  const context = await browser.newContext();
  const page = await context.newPage();
  const cdp = await context.newCDPSession(page);
  await cdp.send('WebAuthn.enable');
  await cdp.send('WebAuthn.addVirtualAuthenticator', {options: {
    protocol: 'ctap2', transport: 'internal', hasResidentKey: true,
    hasUserVerification: true, isUserVerified: true
  }});
  await page.goto(process.env.WIRE_PASSKEY_TEST_URL);
  const result = await page.evaluate(async () => {
  const decode = value => Uint8Array.from(atob(value), c => c.charCodeAt(0));
  const encode = value => btoa(String.fromCharCode(...new Uint8Array(value)))
    .replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/g, '');
  const registerOptions = await (await fetch('/register/options', {method:'POST'})).json();
  const registration = await navigator.credentials.create({publicKey: {
    rp: registerOptions.rp,
    user: {...registerOptions.user, id: decode(registerOptions.user.id)},
    challenge: decode(registerOptions.challenge),
    pubKeyCredParams: [{type:'public-key', alg:-7}],
    timeout: registerOptions.timeout,
    authenticatorSelection: {residentKey:'preferred', userVerification:'preferred'},
    attestation: 'none'
  }});
  const registrationBody = {
    id: registration.id, rawId: encode(registration.rawId),
    clientDataJSON: encode(registration.response.clientDataJSON),
    attestationObject: encode(registration.response.attestationObject)
  };
  const registered = await fetch('/register/verify', {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify(registrationBody)});
  if (!registered.ok) throw new Error('registration rejected: ' + await registered.text());
  const registrationReplay = await fetch('/register/verify', {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify(registrationBody)});
  if (registrationReplay.status !== 401) throw new Error('registration challenge replay status: ' + registrationReplay.status);

  const requestOptions = await (await fetch('/login/options', {method:'POST'})).json();
  const assertion = await navigator.credentials.get({publicKey: {
    rpId: requestOptions.rpId, challenge: decode(requestOptions.challenge),
    allowCredentials: requestOptions.allowCredentials.map(c => ({type:'public-key', id:decode(c.id), transports:c.transports})),
    timeout: requestOptions.timeout, userVerification:'preferred'
  }});
  const assertionBody = {
    id: assertion.id, rawId: encode(assertion.rawId),
    clientDataJSON: encode(assertion.response.clientDataJSON),
    authenticatorData: encode(assertion.response.authenticatorData),
    signature: encode(assertion.response.signature),
    userHandle: assertion.response.userHandle ? encode(assertion.response.userHandle) : ''
  };
  const signedIn = await fetch('/login/verify', {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify(assertionBody)});
  if (!signedIn.ok) throw new Error('sign-in rejected: ' + await signedIn.text());
  const assertionReplay = await fetch('/login/verify', {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify(assertionBody)});
  if (assertionReplay.status !== 401) throw new Error('assertion challenge replay status: ' + assertionReplay.status);
  return 'WERKS_PASSKEY_BROWSER_OK registration=true sign_in=true registration_replay=401 assertion_replay=401';
  });
  console.log(result);
  await context.close();
} finally { await browser.close(); }
`
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "node", "--input-type=module", "-e", browserScript)
	command.Env = append(os.Environ(), "PLAYWRIGHT_MODULE="+playwright, "CHROMIUM_PATH="+chromium, "WIRE_PASSKEY_TEST_URL="+origin)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("Werks virtual-authenticator passkey flow failed: %v\n%s", err, output)
	}
	if !strings.Contains(string(output), "WERKS_PASSKEY_BROWSER_OK") {
		t.Fatalf("passkey browser run did not report success:\n%s", output)
	}
	t.Log(strings.TrimSpace(string(output)))
}

type passkeyTestApp struct {
	origin     string
	challenges *auth.ChallengeStore
	mu         sync.Mutex
	challenge  []byte
	credential *auth.VerifiedCredential
}

func newPasskeyTestApp(origin string) *passkeyTestApp {
	return &passkeyTestApp{origin: origin, challenges: auth.NewChallengeStore(time.Minute, 8)}
}

func (a *passkeyTestApp) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/" {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte("<!doctype html><title>Werks passkey test</title>"))
		return
	}
	if r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/register/options":
		options, err := a.challenges.BuildCreateOptions("alice", auth.PasskeyRP{ID: "localhost", Name: "Wire test"}, auth.PasskeyUser{ID: []byte("alice"), Name: "alice"})
		if err != nil {
			http.Error(w, "could not create registration challenge", http.StatusInternalServerError)
			return
		}
		a.mu.Lock()
		a.challenge = append([]byte(nil), options.Challenge...)
		a.mu.Unlock()
		_ = json.NewEncoder(w).Encode(options)
	case "/register/verify":
		var response browserCredential
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&response); err != nil {
			http.Error(w, "invalid attestation", http.StatusBadRequest)
			return
		}
		clientData, err := base64.RawURLEncoding.DecodeString(response.ClientDataJSON)
		if err != nil {
			http.Error(w, "invalid client data", http.StatusBadRequest)
			return
		}
		attestation, err := base64.RawURLEncoding.DecodeString(response.AttestationObject)
		if err != nil {
			http.Error(w, "invalid attestation object", http.StatusBadRequest)
			return
		}
		rawID, err := base64.RawURLEncoding.DecodeString(response.RawID)
		if err != nil {
			http.Error(w, "invalid credential ID", http.StatusBadRequest)
			return
		}
		a.mu.Lock()
		challenge := append([]byte(nil), a.challenge...)
		a.mu.Unlock()
		credential, err := auth.VerifyRegistration(auth.PasskeyVerifyOptions{RPID: "localhost", Origin: a.origin, Challenge: challenge}, &auth.PasskeyAttestation{
			ID: response.ID, RawID: rawID, ClientDataJSON: clientData, AttestationObject: attestation,
		})
		if err != nil || a.challenges.Consume("alice", challenge) != nil {
			http.Error(w, "registration verification failed", http.StatusUnauthorized)
			return
		}
		a.mu.Lock()
		a.credential = credential
		a.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case "/login/options":
		a.mu.Lock()
		credential := a.credential
		a.mu.Unlock()
		if credential == nil {
			http.Error(w, "credential not found", http.StatusUnauthorized)
			return
		}
		options, err := a.challenges.BuildRequestOptions("alice", "localhost", auth.PasskeyDescriptor{ID: credential.CredentialID, Transports: []string{"internal"}})
		if err != nil {
			http.Error(w, "could not create sign-in challenge", http.StatusInternalServerError)
			return
		}
		a.mu.Lock()
		a.challenge = append([]byte(nil), options.Challenge...)
		a.mu.Unlock()
		_ = json.NewEncoder(w).Encode(options)
	case "/login/verify":
		var response browserCredential
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&response); err != nil {
			http.Error(w, "invalid assertion", http.StatusBadRequest)
			return
		}
		clientData, err := base64.RawURLEncoding.DecodeString(response.ClientDataJSON)
		if err != nil {
			http.Error(w, "invalid client data", http.StatusBadRequest)
			return
		}
		authenticatorData, err := base64.RawURLEncoding.DecodeString(response.AuthenticatorData)
		if err != nil {
			http.Error(w, "invalid authenticator data", http.StatusBadRequest)
			return
		}
		signature, err := base64.RawURLEncoding.DecodeString(response.Signature)
		if err != nil {
			http.Error(w, "invalid signature", http.StatusBadRequest)
			return
		}
		rawID, err := base64.RawURLEncoding.DecodeString(response.RawID)
		if err != nil {
			http.Error(w, "invalid credential ID", http.StatusBadRequest)
			return
		}
		var userHandle []byte
		if response.UserHandle != "" {
			userHandle, err = base64.RawURLEncoding.DecodeString(response.UserHandle)
			if err != nil {
				http.Error(w, "invalid user handle", http.StatusBadRequest)
				return
			}
		}
		a.mu.Lock()
		challenge := append([]byte(nil), a.challenge...)
		credential := a.credential
		a.mu.Unlock()
		if credential == nil {
			http.Error(w, "credential not found", http.StatusUnauthorized)
			return
		}
		verified, err := auth.VerifyAssertion(auth.PasskeyVerifyOptions{RPID: "localhost", Origin: a.origin, Challenge: challenge}, credential, &auth.PasskeyAssertion{
			ID: response.ID, RawID: rawID, ClientDataJSON: clientData, AuthenticatorData: authenticatorData, Signature: signature, UserHandle: userHandle,
		})
		if err != nil || a.challenges.Consume("alice", challenge) != nil {
			http.Error(w, "sign-in verification failed", http.StatusUnauthorized)
			return
		}
		a.mu.Lock()
		credential.SignCount = verified.SignCount
		a.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}
