package main

// The fork's own sign-in: user names and passwords kept in the database, a
// signed session cookie for browsers, and an API key per account that scripts
// and the MCP server send as X-API-Key. It sits in front of everything
// upstream serves, and next to upstream's AUTH_HEADER (a sign-in proxy), which
// still works when set.
//
// Environment:
//
//	ADMIN_USER      name of the account made on first start (default "admin")
//	ADMIN_PASS      its password; without one a random password is logged once
//	SESSION_SECRET  signs the session cookie; without one, sessions end when
//	                the server restarts

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const sessionCookie = "kanban_session"

// SessionData is who a request comes from, read from the cookie or looked up
// from the API key.
type SessionData struct {
	UserID   int    `json:"u"`
	Username string `json:"n"`
	Expires  int64  `json:"e"`
}

type sessionKey struct{}

func sessionOf(r *http.Request) *SessionData {
	s, _ := r.Context().Value(sessionKey{}).(*SessionData)
	return s
}

// enableAccounts switches the sign-in on. Without it (the tests, mostly)
// every request is let through, as upstream does.
func (a *app) enableAccounts(ctx context.Context, secret string) error {
	if secret == "" {
		slog.Warn("SESSION_SECRET is not set: everybody is signed out when the server restarts. Set SESSION_SECRET to keep sessions.")
		a.sessionSecret = make([]byte, 32)
		if _, err := rand.Read(a.sessionSecret); err != nil {
			return err
		}
	} else {
		a.sessionSecret = []byte(secret)
	}
	return a.seedAdmin(ctx)
}

func randomPassword(n int) (string, error) {
	const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	for i := range b {
		b[i] = chars[int(b[i])%len(chars)]
	}
	return string(b), nil
}

// seedAdmin makes the first account when there is none yet.
func (a *app) seedAdmin(ctx context.Context) error {
	n, err := a.store.countAccounts(ctx)
	if err != nil || n > 0 {
		return err
	}
	username := getEnv("ADMIN_USER", "admin")
	password := getEnv("ADMIN_PASS", "")
	if password == "" {
		if password, err = randomPassword(8); err != nil {
			return err
		}
		slog.Warn("AUTH SETUP: no ADMIN_PASS set and no accounts exist; made one with a random password", "username", username, "password", password)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	if err := a.store.insertAccount(ctx, username, string(hash)); err != nil {
		return err
	}
	slog.Info("made the first account", "username", username)
	return nil
}

func (a *app) signSession(payload string) string {
	mac := hmac.New(sha256.New, a.sessionSecret)
	mac.Write([]byte(payload))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (a *app) newSessionCookie(userID int, username string) (*http.Cookie, error) {
	raw, err := json.Marshal(SessionData{UserID: userID, Username: username, Expires: time.Now().Add(24 * time.Hour).Unix()})
	if err != nil {
		return nil, err
	}
	payload := base64.RawURLEncoding.EncodeToString(raw)
	return &http.Cookie{
		Name:     sessionCookie,
		Value:    payload + "." + a.signSession(payload),
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   86400,
	}, nil
}

func (a *app) sessionFromCookie(r *http.Request) *SessionData {
	cookie, err := r.Cookie(sessionCookie)
	if err != nil {
		return nil
	}
	payload, sig, ok := strings.Cut(cookie.Value, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(a.signSession(payload))) {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return nil
	}
	var data SessionData
	if err := json.Unmarshal(raw, &data); err != nil || time.Now().Unix() > data.Expires {
		return nil
	}
	return &data
}

// requireAccount lets a request through when it carries a valid X-API-Key or
// session cookie. A browser without one is sent to the sign-in page; an API
// call or a wrong key gets a 401.
func (a *app) requireAccount(next http.Handler) http.Handler {
	if a.sessionSecret == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p == "/login" || p == "/logout" || p == "/favicon.ico" || p == "/healthz" || p == "/readyz" || strings.HasPrefix(p, "/static/") {
			next.ServeHTTP(w, r)
			return
		}
		if key := r.Header.Get("X-API-Key"); key != "" {
			acct, err := a.store.accountByAPIKey(r.Context(), key)
			if err != nil {
				if !errors.Is(err, errNotFound) {
					slog.Error("looking up an API key", "err", err)
				}
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			session := &SessionData{UserID: acct.ID, Username: acct.Username, Expires: time.Now().Add(24 * time.Hour).Unix()}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), sessionKey{}, session)))
			return
		}
		session := a.sessionFromCookie(r)
		if session == nil {
			switch {
			case strings.HasPrefix(p, "/api/"):
				writeJSONError(w, http.StatusUnauthorized, "Unauthorized: send your API key as X-API-Key")
			case r.Header.Get("HX-Request") != "":
				// htmx follows a redirect and would swap the sign-in page into
				// the board; this makes it go there instead.
				w.Header().Set("HX-Redirect", "/login")
				http.Error(w, "Signed out", http.StatusUnauthorized)
			default:
				http.Redirect(w, r, "/login", http.StatusSeeOther)
			}
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), sessionKey{}, session)))
	})
}

type loginView struct{ Error string }

func (a *app) loginPageHandler(w http.ResponseWriter, r *http.Request) {
	if a.sessionSecret == nil || a.sessionFromCookie(r) != nil {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	a.render(w, r, "login.html", loginView{})
}

func (a *app) loginHandler(w http.ResponseWriter, r *http.Request) {
	if a.sessionSecret == nil {
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	if !parseForm(w, r) {
		return
	}
	acct, err := a.store.accountByUsername(r.Context(), strings.TrimSpace(r.PostForm.Get("username")))
	if err != nil && !errors.Is(err, errNotFound) {
		serverError(w, r, err)
		return
	}
	if err != nil || bcrypt.CompareHashAndPassword([]byte(acct.PasswordHash), []byte(r.PostForm.Get("password"))) != nil {
		a.render(w, r, "login.html", loginView{Error: "Invalid username or password."})
		return
	}
	cookie, err := a.newSessionCookie(acct.ID, acct.Username)
	if err != nil {
		serverError(w, r, err)
		return
	}
	http.SetCookie(w, cookie)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (a *app) logoutHandler(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: "", Path: "/", MaxAge: -1, HttpOnly: true})
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

// rotateAPIKeyHandler gives the signed-in account a new API key; the old one
// stops working at once.
func (a *app) rotateAPIKeyHandler(w http.ResponseWriter, r *http.Request) {
	session := sessionOf(r)
	if session == nil {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	key, err := a.store.rotateAPIKey(r.Context(), session.UserID)
	if err != nil {
		storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"key": key})
}
