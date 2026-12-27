package replayapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEmbeddedWorkbenchAssets(t *testing.T) {
	h:=makeHandler(t)
	for path,contentType:=range map[string]string{
		"/":"text/html","/assets/workbench.css":"text/css","/assets/workbench.mjs":"text/javascript","/assets/trace.mjs":"text/javascript",
	}{
		w:=call(h,httptest.NewRequest(http.MethodGet,path,nil))
		if w.Code!=200||!strings.HasPrefix(w.Header().Get("Content-Type"),contentType)||w.Body.Len()==0||
			w.Header().Get("Cache-Control")!="no-store"||!strings.Contains(w.Header().Get("Content-Security-Policy"),"frame-ancestors 'none'"){
			t.Fatalf("invalid embedded asset %s status=%d",path,w.Code)
		}
		r:=httptest.NewRequest(http.MethodHead,path,nil)
		if w:=call(h,r);w.Code!=200||w.Body.Len()!=0{t.Fatalf("invalid HEAD on %s",path)}
	}
	code(t,call(h,httptest.NewRequest(http.MethodGet,"/assets/../../go.mod",nil)),404,"not_found")
}
