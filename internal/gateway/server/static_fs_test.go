package server_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/mockserver"
	"github.com/nerv-project/nerv/internal/gateway/server"
)

func TestGatewayEmbeddedFSAndDiskOverrideAndFailClosed(t *testing.T) {
	embeddedConsole := fstest.MapFS{
		"index.html":    {Data: []byte("<!doctype html><title>Embedded Console</title><script src=\"/assets/app.js\"></script>")},
		"assets/app.js": {Data: []byte("console.log('embedded-console');")},
	}
	embeddedTCB := fstest.MapFS{
		"confirm/index.html": {Data: []byte("<!doctype html><title>Embedded TCB</title><script src=\"/tcb/assets/tcb.js\"></script>")},
		"assets/tcb.js":      {Data: []byte("console.log('embedded-tcb');")},
	}

	// 1. 仅注入内嵌双 FS 时，/ 与 /tcb/confirm 均独立可用且满足安全头要求
	srv, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-embed",
		LocalTrustOnly: true,
		WebDistFS:      embeddedConsole,
		TCBDistFS:      embeddedTCB,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("请求内嵌控制台失败: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "Embedded Console") {
		t.Fatalf("内嵌控制台响应异常: status=%d body=%q", resp.StatusCode, string(body))
	}

	tcbResp, err := http.Get(ts.URL + "/tcb/confirm")
	if err != nil {
		t.Fatalf("请求内嵌 TCB 失败: %v", err)
	}
	tcbBody, _ := io.ReadAll(tcbResp.Body)
	tcbResp.Body.Close()
	if tcbResp.StatusCode != http.StatusOK ||
		tcbResp.Header.Get("X-Nerv-TCB-Isolated") != "true" ||
		tcbResp.Header.Get("Content-Security-Policy") != server.TCBStrictCSP ||
		!strings.Contains(string(tcbBody), "Embedded TCB") {
		t.Fatalf("内嵌 TCB 响应异常: status=%d iso=%q body=%q",
			tcbResp.StatusCode, tcbResp.Header.Get("X-Nerv-TCB-Isolated"), string(tcbBody))
	}

	// 2. 磁盘 --web-dist / --tcb-dist 显式覆盖优先于内嵌 FS
	diskWeb := t.TempDir()
	diskTCB := t.TempDir()
	_ = os.WriteFile(filepath.Join(diskWeb, "index.html"), []byte("<!doctype html><title>Disk Console</title>"), 0o644)
	_ = os.MkdirAll(filepath.Join(diskTCB, "confirm"), 0o755)
	_ = os.WriteFile(filepath.Join(diskTCB, "confirm", "index.html"), []byte("<!doctype html><title>Disk TCB</title>"), 0o644)

	srvOverride, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-override",
		LocalTrustOnly: true,
		WebDistDir:     diskWeb,
		TCBDistDir:     diskTCB,
		WebDistFS:      embeddedConsole,
		TCBDistFS:      embeddedTCB,
	})
	tsOverride := httptest.NewServer(srvOverride.Handler())
	defer tsOverride.Close()

	rWeb, _ := http.Get(tsOverride.URL + "/")
	bWeb, _ := io.ReadAll(rWeb.Body)
	rWeb.Body.Close()
	if !strings.Contains(string(bWeb), "Disk Console") {
		t.Fatalf("磁盘 WebDistDir 应覆盖内嵌 WebDistFS: %q", string(bWeb))
	}

	rTCB, _ := http.Get(tsOverride.URL + "/tcb/confirm")
	bTCB, _ := io.ReadAll(rTCB.Body)
	rTCB.Body.Close()
	if !strings.Contains(string(bTCB), "Disk TCB") {
		t.Fatalf("磁盘 TCBDistDir 应覆盖内嵌 TCBDistFS: %q", string(bTCB))
	}

	// 3. 显式磁盘 TCBDistDir 与 WebDistDir 重叠时，即使注入了合法 TCBDistFS 也必须 503 fail-closed
	srvOverlap, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-overlap",
		LocalTrustOnly: true,
		WebDistDir:     diskWeb,
		TCBDistDir:     diskWeb,
		TCBDistFS:      embeddedTCB,
	})
	tsOverlap := httptest.NewServer(srvOverlap.Handler())
	defer tsOverlap.Close()
	rOverlap, _ := http.Get(tsOverlap.URL + "/tcb/confirm")
	rOverlap.Body.Close()
	if rOverlap.StatusCode != http.StatusServiceUnavailable || rOverlap.Header.Get("X-Nerv-TCB-Isolated") != "false" {
		t.Fatalf("重叠磁盘 TCBDistDir 必须 503 fail-closed，不可回落内嵌 FS: status=%d iso=%q",
			rOverlap.StatusCode, rOverlap.Header.Get("X-Nerv-TCB-Isolated"))
	}

	// 4. 被污染的 TCBDistFS（含 app.js）必须 503 fail-closed
	poisonedTCB := fstest.MapFS{
		"confirm/index.html": {Data: []byte("ok")},
		"assets/tcb.js":      {Data: []byte("ok")},
		"assets/app.js":      {Data: []byte("poison")},
	}
	srvPoison, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-poison",
		LocalTrustOnly: true,
		TCBDistFS:      poisonedTCB,
	})
	tsPoison := httptest.NewServer(srvPoison.Handler())
	defer tsPoison.Close()
	rPoison, _ := http.Get(tsPoison.URL + "/tcb/confirm")
	rPoison.Body.Close()
	if rPoison.StatusCode != http.StatusServiceUnavailable || rPoison.Header.Get("X-Nerv-TCB-Isolated") != "false" {
		t.Fatalf("被污染的 TCBDistFS 必须 503 fail-closed: status=%d iso=%q",
			rPoison.StatusCode, rPoison.Header.Get("X-Nerv-TCB-Isolated"))
	}
}
