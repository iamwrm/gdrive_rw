package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"time"

	"golang.org/x/oauth2"
)

type credentials struct {
	ID       string `json:"client_id"`
	Secret   string `json:"client_secret"`
	Refresh  string `json:"refresh_token"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

func (c credentials) config() oauth2.Config {
	scope := "https://www.googleapis.com/auth/drive"
	if c.ReadOnly {
		scope += ".readonly"
	}
	return oauth2.Config{ClientID: c.ID, ClientSecret: c.Secret,
		Endpoint: oauth2.Endpoint{AuthURL: "https://accounts.google.com/o/oauth2/v2/auth", TokenURL: "https://oauth2.googleapis.com/token", AuthStyle: oauth2.AuthStyleInParams},
		Scopes:   []string{scope}}
}

func authorize(ctx context.Context, conf oauth2.Config, display func(string)) (string, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	conf.RedirectURL = "http://" + l.Addr().String() + "/"
	b := make([]byte, 32)
	rand.Read(b)
	state := base64.RawURLEncoding.EncodeToString(b)
	verifier := oauth2.GenerateVerifier()
	code := make(chan string, 1)
	s := http.Server{ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/" || r.Method != "GET" || q.Get("state") != state {
			http.Error(w, "Invalid callback", 400)
			return
		}
		select {
		case code <- q.Get("code"):
			fmt.Fprintln(w, "Check the DrivePair terminal to finish.")
		default:
			http.Error(w, "Already received", 409)
		}
	})}
	go s.Serve(l)
	defer s.Close()
	display(conf.AuthCodeURL(state, oauth2.AccessTypeOffline, oauth2.SetAuthURLParam("prompt", "consent"), oauth2.S256ChallengeOption(verifier)))
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case v := <-code:
		if v == "" {
			return "", errors.New("authorization declined")
		}
		token, e := conf.Exchange(ctx, v, oauth2.VerifierOption(verifier))
		if e != nil {
			return "", errors.New("Google token exchange failed")
		}
		if token.RefreshToken == "" {
			return "", errors.New("no refresh token received")
		}
		return token.RefreshToken, nil
	}
}

func ssh(host, command string, data io.Reader) error {
	cmd := exec.Command("ssh", "-T", host, command)
	cmd.Stdin = data
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func login(args []string) error {
	flags := flag.NewFlagSet("login", flag.ContinueOnError)
	save := flags.String("save-only", "", "save credentials to a new private file instead of deploying over SSH")
	allowWrite := flags.Bool("allow-write", false, "request full Google Drive access")
	client := flags.String("client", "client.json", "Google Desktop OAuth JSON")
	binary := flags.String("install", "", "path to Linux executable for server, or 'skip' for credentials only")
	if err := flags.Parse(args); err != nil {
		return err
	}
	host := flags.Arg(0)
	if *save != "" {
		if flags.NArg() != 0 || *binary != "" {
			return errors.New("--save-only cannot be combined with a host or --install")
		}
		*binary = "skip"
	} else if flags.NArg() != 1 || !regexp.MustCompile("^[-a-zA-Z0-9_.@]+$").MatchString(host) || host[0] == '-' {
		return errors.New("usage: drivepair login [--client client.json] [--install linux-binary] user@server")
	}
	data, err := os.ReadFile(*client)
	if err != nil {
		return err
	}
	var app struct{ Installed credentials }
	if json.Unmarshal(data, &app) != nil || app.Installed.ID == "" || app.Installed.Secret == "" {
		return errors.New("expected Google Desktop app JSON")
	}
	if *binary == "" {
		if runtime.GOOS != "linux" {
			return errors.New("provide --install with the server's Linux binary")
		}
		*binary, err = os.Executable()
		if err != nil {
			return err
		}
	}
	const setup = "set -eu; umask 077; mkdir -p ~/.drivepair; cd ~/.drivepair; chmod 700 .; "
	if *binary != "skip" {
		f, e := os.Open(*binary)
		if e != nil {
			return e
		}
		defer f.Close()
		if err = ssh(host, setup+"t=$(mktemp ./bin.XXXXXX); cat > $t; chmod 700 $t; $t version; mv -f $t drivepair", f); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	app.Installed.ReadOnly = !*allowWrite
	app.Installed.Refresh, err = authorize(ctx, app.Installed.config(), func(link string) { fmt.Println("Open on this computer within five minutes:\n" + link) })
	if err != nil {
		return err
	}
	data, _ = json.Marshal(app.Installed)
	if *save != "" {
		f, err := os.OpenFile(*save, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		_, err = f.Write(data)
		return errors.Join(err, f.Close())
	}
	if err = ssh(host, setup+"t=$(mktemp ./auth.XXXXXX); cat > $t; mv -f $t auth.json", bytes.NewReader(data)); err != nil {
		return err
	}
	fmt.Println("Connected. On the server run ~/.drivepair/drivepair mount /path/to/empty-directory")
	return nil
}

var pinCommand = func(string, []string) error { return errors.New("pin requires Linux") }
var historyCommand = func([]string) error { return errors.New("history requires Linux") }
var pairCommand = func([]string) error { return errors.New("fs requires Linux") }

func run() error {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "version":
			fmt.Println("DrivePair Go V4", runtime.GOOS, runtime.GOARCH)
			return nil
		case "login":
			return login(os.Args[2:])
		case "v4":
			return v4(os.Args[2:])
		case "workspace":
			return workspace(os.Args[2:])
		case "mount":
			return mount(os.Args[2:])
		case "pin", "unpin", "refresh":
			return pinCommand(os.Args[1], os.Args[2:])
		case "history":
			return historyCommand(os.Args[2:])
		case "fs":
			return pairCommand(os.Args[2:])
		}
	}
	return errors.New("usage: drivepair login [options] user@server | mount [options] DIRECTORY | workspace | v4 | fs | pin PATH | unpin PATH | refresh | history | version")
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
