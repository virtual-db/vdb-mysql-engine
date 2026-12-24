// Package statements_test — tests/connect_test.go
//
// Connect over the socket: the answer to a login is that of
// vdb.connection.opened, and only a login that succeeded runs it.
package statements_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	core "github.com/virtual-db/vdb-core"

	. "github.com/virtual-db/vdb-mysql-engine/internal/statements"
	"github.com/virtual-db/vdb-mysql-engine/protocol"
)

func TestConnect(t *testing.T) {
	app := core.New(core.Config{})
	var ran []string
	app.Attach("vdb.connection.opened.accept", 5, func(ctx, p any) (any, any, error) {
		if strings.Contains(fmt.Sprintf("%+v", p), "User:refused") {
			return ctx, p, errors.New("no entry for this user")
		}
		return ctx, p, nil
	})
	app.Attach("vdb.connection.opened.emit", 5, func(ctx, p any) (any, any, error) {
		ran = append(ran, fmt.Sprintf("%+v", p))
		return ctx, p, nil
	})
	h, err := New(app.DriverAPI(), nil)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "vdb.sock")
	srv, err := protocol.Listen(path, "test", protocol.Handlers{Event: h})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c, err := protocol.Dial(path, protocol.ConnKind_CONN_EVENT, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	connect := func(id uint64, account string, code uint32) error {
		return c.Call(protocol.OpConnect, &protocol.Event{Kind: protocol.EventKind_EVENT_CONNECT, ConnId: id, Account: account, Host: "h", ErrorCode: code}, nil)
	}
	if err := connect(1, "app", 0); err != nil {
		t.Errorf("an accepted login: %v", err)
	}
	var re *protocol.RemoteError
	if err := connect(2, "refused", 0); !errors.As(err, &re) || re.E.Code != uint32(core.ErrRefused) || !strings.Contains(re.E.Message, "no entry for this user") {
		t.Errorf("a login the plugin refuses: %v", err)
	}
	if err := connect(3, "app", 1045); err != nil {
		t.Errorf("a login mysqld refused: %v", err)
	}
	if err := connect(4, "refused", 1045); err != nil {
		t.Errorf("a login mysqld refused already: %v", err)
	}
	if err := connect(5, "app", 0); err != nil {
		t.Errorf("a login after a refused one: %v", err)
	}
	if want := []string{"{ConnectionID:1 User:app Address:h}", "{ConnectionID:5 User:app Address:h}"}; !slices.Equal(ran, want) {
		t.Errorf("opened %v, want %v", ran, want)
	}
}
