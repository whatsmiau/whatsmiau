package controllers

import (
	"encoding/base64"
	"net/http"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/verbeux-ai/whatsmiau/env"
	"github.com/verbeux-ai/whatsmiau/lib/secret"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
	"golang.org/x/net/context"
)

const cloudCreateBody = `{"instanceName":"inst","provider":"cloud","cloud":{"wabaId":"w1","phoneNumberId":"p1","accessToken":"EAAG-secret"}}`

func cloudRepo(t *testing.T) *instances.RedisInstance {
	t.Helper()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return instances.NewRedis(client)
}

func withCloudKey(t *testing.T) []byte {
	t.Helper()
	key := []byte("0123456789abcdef0123456789abcdef")
	previous := env.Env.CloudTokenEncKey
	env.Env.CloudTokenEncKey = base64.StdEncoding.EncodeToString(key)
	t.Cleanup(func() { env.Env.CloudTokenEncKey = previous })
	return key
}

func TestCreateCloudInstanceSealsTokenAndHidesIt(t *testing.T) {
	key := withCloudKey(t)
	repo := cloudRepo(t)

	rec := serveInstanceCreate(t, repo, cloudCreateBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "EAAG-secret") || strings.Contains(rec.Body.String(), "enc:v1:") {
		t.Fatalf("create response leaks the token: %s", rec.Body.String())
	}

	stored, err := repo.FindByPhoneNumberID(context.Background(), "p1")
	if err != nil {
		t.Fatal(err)
	}
	plain, err := secret.Open(key, stored.Cloud.AccessToken)
	if err != nil || plain != "EAAG-secret" {
		t.Fatalf("stored token = %q (open %q, %v)", stored.Cloud.AccessToken, plain, err)
	}
	if stored.ProxyHost != "" {
		t.Fatalf("cloud instances must not get a proxy, got %q", stored.ProxyHost)
	}

	list := serveInstanceList(t, repo)
	if list.Code != http.StatusOK || strings.Contains(list.Body.String(), "enc:v1:") || !strings.Contains(list.Body.String(), `"phoneNumberId":"p1"`) {
		t.Fatalf("list = %d %s", list.Code, list.Body.String())
	}
}

func TestCreateCloudInstanceRejectsInvalidInput(t *testing.T) {
	withCloudKey(t)
	for name, tc := range map[string]struct {
		body string
		want int
	}{
		"missing credentials":   {`{"instanceName":"inst","provider":"cloud"}`, http.StatusBadRequest},
		"missing token":         {`{"instanceName":"inst","provider":"cloud","cloud":{"wabaId":"w1","phoneNumberId":"p1"}}`, http.StatusBadRequest},
		"credentials w/o cloud": {`{"instanceName":"inst","cloud":{"wabaId":"w1","phoneNumberId":"p1","accessToken":"t"}}`, http.StatusBadRequest},
		"unknown provider":      {`{"instanceName":"inst","provider":"baileys"}`, http.StatusBadRequest},
		"migration not allowed": {`{"instanceName":"inst","provider":"cloud","migration":{"creds":{}},"cloud":{"wabaId":"w1","phoneNumberId":"p1","accessToken":"t"}}`, http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			if rec := serveInstanceCreate(t, cloudRepo(t), tc.body); rec.Code != tc.want {
				t.Fatalf("status = %d, want %d, body = %s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}

func TestCreateCloudInstanceConflictsOnLinkedPhone(t *testing.T) {
	withCloudKey(t)
	repo := cloudRepo(t)
	if rec := serveInstanceCreate(t, repo, cloudCreateBody); rec.Code != http.StatusCreated {
		t.Fatalf("first create = %d", rec.Code)
	}
	second := strings.Replace(cloudCreateBody, `"inst"`, `"other"`, 1)
	if rec := serveInstanceCreate(t, repo, second); rec.Code != http.StatusConflict {
		t.Fatalf("second create = %d, want 409, body = %s", rec.Code, rec.Body.String())
	}
}

func TestCreateCloudInstanceRequiresKey(t *testing.T) {
	previous := env.Env.CloudTokenEncKey
	env.Env.CloudTokenEncKey = ""
	t.Cleanup(func() { env.Env.CloudTokenEncKey = previous })

	if rec := serveInstanceCreate(t, cloudRepo(t), cloudCreateBody); rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}
