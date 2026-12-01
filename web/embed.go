package web

import _ "embed"

// IndexHTML 内嵌单页 Web 控制台 HTML。
//
//go:embed index.html
var IndexHTML []byte
