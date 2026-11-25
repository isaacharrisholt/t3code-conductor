// fakeconductor serves an in-memory Conductor API with sample data, for trying the gateway
// against a real T3 Code client without a Conductor account:
//
//	go run ./tools/fakeconductor -listen 127.0.0.1:3790
//	CONDUCTOR_API_KEY=test-key CONDUCTOR_API_URL=http://127.0.0.1:3790 t3code-conductor
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/internal/fakeconductor"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:3790", "address to listen on")
	remote := flag.String("remote", "git@github.com:isaacharrisholt/t3code-conductor.git", "git remote of the sample project")
	flag.Parse()

	fake := fakeconductor.New()
	fake.ReplyAfter = 3 * time.Second
	fake.AddProject("proj-1", "t3code-conductor", *remote)
	fake.AddWorkspace("ws-1", "proj-1", "fix-login-redirect")
	fake.AddSession("sess-1", "ws-1", "Fix the login redirect", "The login page redirects to / instead of the page you came from. Fix it.")
	fake.AddSession("sess-2", "ws-1", "Write tests for the redirect", "Add tests for the redirect fix.")
	fake.AddWorkspace("ws-2", "proj-1", "dark-mode")
	fake.AddSession("sess-3", "ws-2", "Add dark mode", "Add a dark mode toggle to settings.")
	fake.AddWorkspace("ws-archie", "proj-1", "archie-nightly")
	fake.AddSession("sess-archie", "ws-archie", "[Archie] Nightly triage", "Triage last night's issues.")
	fake.AddSection("Archie", "ws-archie")
	fake.Pin("ws-2")

	log.Printf("fake Conductor on http://%s (API key: test-key)", *listen)
	log.Fatal(http.ListenAndServe(*listen, fake))
}
