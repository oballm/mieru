package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/enfein/mieru/v3/apis/client"
	"github.com/enfein/mieru/v3/apis/constant"
	"github.com/enfein/mieru/v3/apis/model"
	"github.com/enfein/mieru/v3/pkg/appctl/appctlpb"
	"google.golang.org/protobuf/proto"
)

func testUser(name, password string) *appctlpb.User {
	return &appctlpb.User{Name: proto.String(name), Password: proto.String(password)}
}

func freePort(t *testing.T, network string) int {
	t.Helper()
	switch network {
	case "tcp":
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().(*net.TCPAddr).Port
	default:
		c, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		return c.LocalAddr().(*net.UDPAddr).Port
	}
}

// startEchoServer starts a mieru server that answers every proxy request
// itself by echoing the data back.
func startEchoServer(t *testing.T, protocol appctlpb.TransportProtocol, port int, users ...*appctlpb.User) Server {
	t.Helper()
	s := NewServer()
	err := s.Store(&ServerConfig{Config: &appctlpb.ServerConfig{
		PortBindings: []*appctlpb.PortBinding{{Port: proto.Int32(int32(port)), Protocol: protocol.Enum()}},
		Users:        users,
	}})
	if err != nil {
		t.Fatalf("Store() failed: %v", err)
	}
	if err := s.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}
	t.Cleanup(func() { s.Stop() })
	go func() {
		for {
			conn, _, err := s.Accept()
			if err != nil {
				if !s.IsRunning() {
					return
				}
				continue
			}
			go func() {
				defer conn.Close()
				resp := &model.Response{
					Reply:    constant.Socks5ReplySuccess,
					BindAddr: model.AddrSpec{IP: net.IPv4zero, Port: 0},
				}
				if err := resp.WriteToSocks5(conn); err != nil {
					return
				}
				io.Copy(conn, conn)
			}()
		}
	}()
	return s
}

func startClient(t *testing.T, protocol appctlpb.TransportProtocol, port int, user *appctlpb.User) client.Client {
	t.Helper()
	c := client.NewClient()
	err := c.Store(&client.ClientConfig{Profile: &appctlpb.ClientProfile{
		ProfileName: proto.String("test"),
		User:        user,
		Servers: []*appctlpb.ServerEndpoint{{
			IpAddress:    proto.String("127.0.0.1"),
			PortBindings: []*appctlpb.PortBinding{{Port: proto.Int32(int32(port)), Protocol: protocol.Enum()}},
		}},
	}})
	if err != nil {
		t.Fatalf("client Store() failed: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("client Start() failed: %v", err)
	}
	t.Cleanup(func() { c.Stop() })
	return c
}

func dial(c client.Client) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return c.DialContext(ctx, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9})
}

// roundTrip writes a message and reads it back.
func roundTrip(conn net.Conn, msg string) error {
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	defer conn.SetDeadline(time.Time{})
	if _, err := conn.Write([]byte(msg)); err != nil {
		return err
	}
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, got); err != nil {
		return err
	}
	if !bytes.Equal(got, []byte(msg)) {
		return errors.New("echo mismatch")
	}
	return nil
}

func mustWork(t *testing.T, c client.Client, who string) net.Conn {
	t.Helper()
	conn, err := dial(c)
	if err != nil {
		t.Fatalf("%s: dial failed: %v", who, err)
	}
	if err := roundTrip(conn, "hello "+who); err != nil {
		t.Fatalf("%s: round trip failed: %v", who, err)
	}
	return conn
}

func mustFail(t *testing.T, c client.Client, who string) {
	t.Helper()
	conn, err := dial(c)
	if err != nil {
		return
	}
	defer conn.Close()
	if err := roundTrip(conn, "hello "+who); err == nil {
		t.Fatalf("%s: proxy still works, want rejected", who)
	}
}

// mustBeClosed checks that an established connection stops working.
func mustBeClosed(t *testing.T, conn net.Conn, who string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := roundTrip(conn, "ping"); err != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s: established connection still works, want closed", who)
}

func TestUpdateUsers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol appctlpb.TransportProtocol
	}{
		{"TCP", appctlpb.TransportProtocol_TCP},
		{"UDP", appctlpb.TransportProtocol_UDP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			network := "tcp"
			if tc.protocol == appctlpb.TransportProtocol_UDP {
				network = "udp"
			}
			port := freePort(t, network)
			alice, bob, carol := testUser("alice", "pa"), testUser("bob", "pb"), testUser("carol", "pc")
			s := startEchoServer(t, tc.protocol, port, alice, bob)

			aliceClient := startClient(t, tc.protocol, port, alice)
			bobClient := startClient(t, tc.protocol, port, bob)
			carolClient := startClient(t, tc.protocol, port, carol)

			aliceConn := mustWork(t, aliceClient, "alice")
			bobConn := mustWork(t, bobClient, "bob")
			mustFail(t, carolClient, "carol before added")

			// Remove alice, add carol.
			if err := s.UpdateUsers([]*appctlpb.User{bob, carol}); err != nil {
				t.Fatalf("UpdateUsers() failed: %v", err)
			}
			// A TCP underlay is authenticated only once and a UDP session
			// from a known address bypasses the users, so the server has to
			// close them; check both.
			mustBeClosed(t, aliceConn, "alice")
			mustFail(t, aliceClient, "alice after removed")
			if err := roundTrip(bobConn, "still here"); err != nil {
				t.Fatalf("bob: established connection broke: %v", err)
			}
			// A client that was rejected keeps a dead connection: the
			// server never answers or closes an unauthenticated TCP
			// connection (anti-probing), so that client's first try after
			// being added fails. Check with a fresh client.
			_ = carolClient
			carolClient = startClient(t, tc.protocol, port, carol)
			mustWork(t, carolClient, "carol after added")

			// Changing bob's password must cut bob off too.
			if err := s.UpdateUsers([]*appctlpb.User{testUser("bob", "new"), carol}); err != nil {
				t.Fatalf("UpdateUsers() failed: %v", err)
			}
			mustBeClosed(t, bobConn, "bob")
			mustFail(t, bobClient, "bob with old password")

			cfg, err := s.Load()
			if err != nil {
				t.Fatal(err)
			}
			if got := len(cfg.Config.GetUsers()); got != 2 {
				t.Fatalf("Load() has %d users, want 2", got)
			}
		})
	}
}

func TestUpdateUsersRejectsInvalid(t *testing.T) {
	if err := NewServer().UpdateUsers([]*appctlpb.User{testUser("a", "b")}); !errors.Is(err, ErrNoServerConfig) {
		t.Fatalf("UpdateUsers() before Store = %v, want ErrNoServerConfig", err)
	}
	port := freePort(t, "tcp")
	s := startEchoServer(t, appctlpb.TransportProtocol_TCP, port, testUser("a", "b"))
	if err := s.UpdateUsers(nil); !errors.Is(err, ErrInvalidServerConfig) {
		t.Fatalf("UpdateUsers(nil) = %v, want ErrInvalidServerConfig", err)
	}
	if err := s.UpdateUsers([]*appctlpb.User{testUser("", "b")}); !errors.Is(err, ErrInvalidServerConfig) {
		t.Fatalf("UpdateUsers(empty name) = %v, want ErrInvalidServerConfig", err)
	}
	// The old users still work after a rejected update.
	mustWork(t, startClient(t, appctlpb.TransportProtocol_TCP, port, testUser("a", "b")), "a")
}

// establishedOnPort counts ESTABLISHED TCP sockets whose local port is port,
// that is the server side of each underlay. ok is false where /proc/net/tcp
// is not available.
func establishedOnPort(port int) (n int, ok bool) {
	suffix := fmt.Sprintf(":%04X", port)
	for _, name := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		f, err := os.Open(name)
		if err != nil {
			continue
		}
		ok = true
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			fields := strings.Fields(sc.Text())
			if len(fields) > 3 && strings.HasSuffix(fields[1], suffix) && fields[3] == "01" {
				n++
			}
		}
		f.Close()
	}
	return n, ok
}

func waitEstablished(port, want int, within time.Duration) (got int) {
	deadline := time.Now().Add(within)
	for {
		got, _ = establishedOnPort(port)
		if got == want || time.Now().After(deadline) {
			return got
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// A removed user's TCP underlay must be closed on the server, not only stop
// carrying data. Closing it used to race with the underlay's read loop: the
// read woke on Close's deadline before the underlay was marked closed,
// retried with a fresh 60-120 s deadline, and held the socket open until
// that expired.
func TestUpdateUsersClosesRemovedTCPUnderlay(t *testing.T) {
	if _, ok := establishedOnPort(0); !ok {
		t.Skip("needs /proc/net/tcp")
	}
	port := freePort(t, "tcp")
	alice, bob := testUser("alice", "pa"), testUser("bob", "pb")
	s := startEchoServer(t, appctlpb.TransportProtocol_TCP, port, alice, bob)
	aliceConn := mustWork(t, startClient(t, appctlpb.TransportProtocol_TCP, port, alice), "alice")
	bobConn := mustWork(t, startClient(t, appctlpb.TransportProtocol_TCP, port, bob), "bob")
	if got := waitEstablished(port, 2, 3*time.Second); got != 2 {
		t.Fatalf("server has %d established underlays, want 2", got)
	}

	if err := s.UpdateUsers([]*appctlpb.User{bob}); err != nil {
		t.Fatalf("UpdateUsers() failed: %v", err)
	}
	// Closing the sessions takes about a second; allow a few.
	if got := waitEstablished(port, 1, 5*time.Second); got != 1 {
		t.Fatalf("server still has %d established underlays 5s after removing alice, want 1", got)
	}
	mustBeClosed(t, aliceConn, "alice")
	if err := roundTrip(bobConn, "still here"); err != nil {
		t.Fatalf("bob: established connection broke: %v", err)
	}
}

// A removed user's UDP session must be closed on the client too, not only
// stop carrying data. The server used to unregister the session before
// closing it, so its close request could not be sent and the client kept the
// session until its own idle timeout (over a minute).
func TestUpdateUsersClosesRemovedUDPSession(t *testing.T) {
	port := freePort(t, "udp")
	alice, bob := testUser("alice", "pa"), testUser("bob", "pb")
	s := startEchoServer(t, appctlpb.TransportProtocol_UDP, port, alice, bob)
	aliceConn := mustWork(t, startClient(t, appctlpb.TransportProtocol_UDP, port, alice), "alice")
	bobConn := mustWork(t, startClient(t, appctlpb.TransportProtocol_UDP, port, bob), "bob")

	if err := s.UpdateUsers([]*appctlpb.User{bob}); err != nil {
		t.Fatalf("UpdateUsers() failed: %v", err)
	}
	aliceConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err := aliceConn.Read(make([]byte, 64))
	// mieru reports a read timeout as a plain TIMEOUT error, so require the
	// end of the session itself.
	if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("alice's session not closed 5s after removal (read: %v)", err)
	}
	if err := roundTrip(bobConn, "still here"); err != nil {
		t.Fatalf("bob: established connection broke: %v", err)
	}
}
