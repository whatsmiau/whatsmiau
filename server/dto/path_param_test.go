package dto

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
)

// Path parameters identify the instance the caller was authorized for. echo's
// Bind decodes the body after the path, so a field the body decoder can fill
// is replaced by the body, redirecting the request to another instance:
// encoding/json matches "instanceId" case-insensitively and encoding/xml
// matches the <InstanceID> element by the Go field name. Form bodies are not
// affected because echo binds them only by explicit form tags.
func TestPathParamFieldsAreNotDecodedFromBody(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			spec, ok := node.(*ast.TypeSpec)
			if !ok {
				return true
			}
			structType, ok := spec.Type.(*ast.StructType)
			if !ok {
				return true
			}
			for _, field := range structType.Fields.List {
				if field.Tag == nil {
					continue
				}
				raw, err := strconv.Unquote(field.Tag.Value)
				if err != nil {
					t.Fatalf("%s.%s: invalid tag", spec.Name.Name, fieldName(field))
				}
				tag := reflect.StructTag(raw)
				if _, ok := tag.Lookup("param"); !ok {
					continue
				}
				checked++
				for _, decoder := range []string{"json", "xml"} {
					if tag.Get(decoder) != "-" {
						t.Errorf("%s: %s.%s has a path param tag but can be decoded from a %s body; add %s:\"-\"",
							name, spec.Name.Name, fieldName(field), decoder, decoder)
					}
				}
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("no path param fields found; the source scan is broken")
	}
}

func fieldName(field *ast.Field) string {
	if len(field.Names) == 0 {
		return "<embedded>"
	}
	return field.Names[0].Name
}

func TestBodyCannotReplacePathInstance(t *testing.T) {
	bodies := []string{
		`{"number":"5511999999999","text":"hi","instanceId":"victim"}`,
		`{"number":"5511999999999","text":"hi","InstanceID":"victim"}`,
		`{"number":"5511999999999","text":"hi","instanceid":"victim"}`,
	}
	for _, body := range bodies {
		var request SendTextRequest
		bindPath(t, http.MethodPost, "/v1/message/sendText/:instance", "/v1/message/sendText/caller", echo.MIMEApplicationJSON, body, &request)
		if request.InstanceID != "caller" {
			t.Fatalf("body %s replaced the path instance with %q", body, request.InstanceID)
		}
		if request.Text != "hi" {
			t.Fatalf("body fields were not decoded: %+v", request)
		}
	}
}

func TestBodyCannotReplacePathInstanceID(t *testing.T) {
	for _, body := range []string{`{"id":"victim"}`, `{"ID":"victim","alwaysOnline":true}`} {
		var request UpdateInstanceRequest
		bindPath(t, http.MethodPut, "/v1/instance/:id", "/v1/instance/caller", echo.MIMEApplicationJSON, body, &request)
		if request.ID != "caller" {
			t.Fatalf("body %s replaced the path id with %q", body, request.ID)
		}
	}
}

func TestXMLBodyCannotReplacePathInstance(t *testing.T) {
	for _, contentType := range []string{echo.MIMEApplicationXML, echo.MIMETextXML} {
		var request SendTextRequest
		body := `<SendTextRequest><InstanceID>victim</InstanceID></SendTextRequest>`
		bindPath(t, http.MethodPost, "/v1/message/sendText/:instance", "/v1/message/sendText/caller", contentType, body, &request)
		if request.InstanceID != "caller" {
			t.Fatalf("%s body replaced the path instance with %q", contentType, request.InstanceID)
		}

		var update UpdateInstanceRequest
		bindPath(t, http.MethodPut, "/v1/instance/:id", "/v1/instance/caller", contentType, `<UpdateInstanceRequest><ID>victim</ID></UpdateInstanceRequest>`, &update)
		if update.ID != "caller" {
			t.Fatalf("%s body replaced the path id with %q", contentType, update.ID)
		}
	}
}

func bindPath(t *testing.T, method, route, target, contentType, body string, out any) {
	t.Helper()
	app := echo.New()
	bound := false
	app.Add(method, route, func(ctx echo.Context) error {
		bound = true
		return ctx.Bind(out)
	})
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, contentType)
	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, req)
	if !bound || rec.Code != http.StatusOK {
		t.Fatalf("bind failed: status %d body %s", rec.Code, rec.Body.String())
	}
}
