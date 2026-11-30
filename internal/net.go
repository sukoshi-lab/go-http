package internal

import (
	"crypto/tls"
	"time"

	"github.com/sukoshi-lab/go-http/internal/dialer"
	"github.com/sukoshi-lab/go-http/utils/netpool"
)

var defaultDialer = &dialer.CoreDialer{
	TLSConfig: &tls.Config{
		NextProtos: []string{"h2", "http/1.1"},
	},
	ProxyConfig: &dialer.ProxyConfig{
		TLSConfig:      &tls.Config{}, // don't want h2
		ResolveLocally: false,
	},
	ConnPool: netpool.NewGroup(100, 100, 90*time.Second),
}
