package replayapi

import (
	"embed"
	"net/http"
)

// The application is compiled into the local binary. No runtime file paths,
// remote fonts, scripts, CDN assets or template-generated HTML are needed.
//go:embed web/index.html web/workbench.css web/workbench.mjs web/trace.mjs web/decision.mjs
var workbenchFiles embed.FS

func workbench(w http.ResponseWriter,r *http.Request)bool{
	var name,contentType string
	switch r.URL.Path{
	case "/":
		name,contentType="web/index.html","text/html; charset=utf-8"
	case "/assets/workbench.css":
		name,contentType="web/workbench.css","text/css; charset=utf-8"
	case "/assets/workbench.mjs":
		name,contentType="web/workbench.mjs","text/javascript; charset=utf-8"
	case "/assets/decision.mjs":
		name,contentType="web/decision.mjs","text/javascript; charset=utf-8"
	case "/assets/trace.mjs":
		name,contentType="web/trace.mjs","text/javascript; charset=utf-8"
	default:return false
	}
	if r.Method!=http.MethodGet&&r.Method!=http.MethodHead{
		w.Header().Set("Allow","GET, HEAD")
		fail(w,http.StatusMethodNotAllowed,"method_not_allowed","use GET or HEAD")
		return true
	}
	data,err:=workbenchFiles.ReadFile(name)
	if err!=nil{
		fail(w,http.StatusInternalServerError,"asset_unavailable","workbench asset missing")
		return true
	}
	w.Header().Set("Content-Type",contentType)
	w.Header().Set("Cache-Control","no-store")
	w.Header().Set("X-Content-Type-Options","nosniff")
	w.Header().Set("Referrer-Policy","no-referrer")
	w.Header().Set("Content-Security-Policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
	w.WriteHeader(200)
	if r.Method==http.MethodGet{_,_=w.Write(data)}
	return true
}
