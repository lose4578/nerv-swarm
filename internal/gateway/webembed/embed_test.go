package webembed_test

import (
	"testing"
	"testing/fstest"

	"github.com/nerv-project/nerv/internal/gateway/webembed"
)

func TestValidateTCBFS(t *testing.T) {
	valid := fstest.MapFS{
		"confirm/index.html": {Data: []byte("<!doctype html><script src=\"/tcb/assets/tcb.js\"></script>")},
		"assets/tcb.js":      {Data: []byte("console.log('tcb');")},
		"assets/tcb.css":     {Data: []byte("body{}")},
	}
	if !webembed.ValidateTCBFS(valid) {
		t.Fatal("合法 TCB 文件系统应通过校验")
	}

	cases := []struct {
		name string
		fsys fstest.MapFS
	}{
		{
			name: "仅占位文件",
			fsys: fstest.MapFS{".gitkeep": {Data: nil}},
		},
		{
			name: "缺少 confirm/index.html",
			fsys: fstest.MapFS{"assets/tcb.js": {Data: []byte("ok")}},
		},
		{
			name: "缺少 assets/tcb.js",
			fsys: fstest.MapFS{"confirm/index.html": {Data: []byte("ok")}},
		},
		{
			name: "混入 app.js",
			fsys: fstest.MapFS{
				"confirm/index.html": {Data: []byte("ok")},
				"assets/tcb.js":      {Data: []byte("ok")},
				"assets/app.js":      {Data: []byte("bad")},
			},
		},
		{
			name: "混入 tokens.css",
			fsys: fstest.MapFS{
				"confirm/index.html": {Data: []byte("ok")},
				"assets/tcb.js":      {Data: []byte("ok")},
				"assets/tokens.css":  {Data: []byte("bad")},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if webembed.ValidateTCBFS(tc.fsys) {
				t.Fatalf("预期 %s 校验失败，但被放行", tc.name)
			}
		})
	}
}

func TestValidateConsoleFS(t *testing.T) {
	valid := fstest.MapFS{
		"index.html":    {Data: []byte("<!doctype html>")},
		"assets/app.js": {Data: []byte("console.log('app');")},
	}
	if !webembed.ValidateConsoleFS(valid) {
		t.Fatal("合法 Console 文件系统应通过校验")
	}

	withTCB := fstest.MapFS{
		"index.html":    {Data: []byte("<!doctype html>")},
		"assets/app.js": {Data: []byte("ok")},
		"assets/tcb.js": {Data: []byte("bad")},
	}
	if webembed.ValidateConsoleFS(withTCB) {
		t.Fatal("含 assets/tcb.js 的 Console 文件系统必须被拒绝")
	}

	if webembed.ValidateConsoleFS(fstest.MapFS{".gitkeep": {Data: nil}}) {
		t.Fatal("仅含 .gitkeep 的 Console 文件系统不应判为就绪")
	}
}
