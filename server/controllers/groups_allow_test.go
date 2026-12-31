package controllers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/labstack/echo/v4"
	"github.com/verbeux-ai/whatsmiau/repositories/instances"
)

func TestInstanceGroupsAllow(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	repo := instances.NewRedis(client)
	app := echo.New()
	app.POST("/v1/instance/create", NewInstances(repo, nil).Create)
	create := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/instance/create", strings.NewReader(body))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		app.ServeHTTP(rec, req)
		return rec
	}
	stored := func() []string {
		t.Helper()
		list, err := repo.List(context.Background(), "inst")
		if err != nil || len(list) != 1 {
			t.Fatalf("list: %v %v", list, err)
		}
		return list[0].GroupsAllow
	}
	for _, body := range []string{
		`{"instanceName":"inst","groupsAllow":["5511999999999@s.whatsapp.net"]}`,
		`{"instanceName":"inst","groupsAllow":["1@g.us"],"groupsIgnore":true}`,
	} {
		if rec := create(body); rec.Code != http.StatusBadRequest {
			t.Fatalf("%s = %d (%s)", body, rec.Code, rec.Body.String())
		}
	}
	if rec := create(`{"instanceName":"inst","groupsAllow":[" 1@g.us","1@g.us"]}`); rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"groupsAllow":["1@g.us"]`) {
		t.Fatalf("create = %d (%s)", rec.Code, rec.Body.String())
	}
	many := make([]string, maxGroupsAllow+1)
	for i := range many {
		many[i] = fmt.Sprintf(`"%d@g.us"`, i)
	}
	for _, step := range []struct {
		name, body string
		status     int
		want       []string
	}{
		{"replaces, trims and removes duplicates", `{"groupsAllow":[" 2@g.us","3-4@g.us","2@g.us"]}`, 201, []string{"2@g.us", "3-4@g.us"}},
		{"omitted keeps", `{"readMessages":true}`, 201, []string{"2@g.us", "3-4@g.us"}},
		{"null keeps", `{"groupsAllow":null}`, 201, []string{"2@g.us", "3-4@g.us"}},
		{"with groupsOnly", `{"groupsOnly":true}`, 201, []string{"2@g.us", "3-4@g.us"}},
		{"private chat", `{"groupsAllow":["5511999999999@s.whatsapp.net"]}`, 400, []string{"2@g.us", "3-4@g.us"}},
		{"no server", `{"groupsAllow":["2"]}`, 400, []string{"2@g.us", "3-4@g.us"}},
		{"empty item", `{"groupsAllow":[""]}`, 400, []string{"2@g.us", "3-4@g.us"}},
		{"too many", `{"groupsAllow":[` + strings.Join(many, ",") + `]}`, 400, []string{"2@g.us", "3-4@g.us"}},
		{"maximum", `{"groupsAllow":[` + strings.Join(many[:maxGroupsAllow], ",") + `]}`, 201, nil},
		{"back to one", `{"groupsAllow":["2@g.us"]}`, 201, []string{"2@g.us"}},
		{"groupsIgnore with a stored list", `{"groupsOnly":false,"groupsIgnore":true}`, 400, []string{"2@g.us"}},
		{"groupsIgnore while clearing", `{"groupsOnly":false,"groupsIgnore":true,"groupsAllow":[]}`, 201, []string{}},
		{"list with stored groupsIgnore", `{"groupsAllow":["2@g.us"]}`, 400, []string{}},
		{"empty list with groupsIgnore", `{"groupsAllow":[]}`, 201, []string{}},
	} {
		rec := serveInstanceUpdate(t, repo, step.body)
		if rec.Code != step.status {
			t.Fatalf("%s: status = %d (%s), want %d", step.name, rec.Code, rec.Body.String(), step.status)
		}
		got := stored()
		if step.want == nil {
			if len(got) != maxGroupsAllow {
				t.Fatalf("%s: stored %d groups", step.name, len(got))
			}
		} else if !slices.Equal(got, step.want) {
			t.Fatalf("%s: stored %v, want %v", step.name, got, step.want)
		}
	}
}
