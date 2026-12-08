// fakeconductor serves an in-memory Conductor API with sample data, for trying the gateway
// against a real T3 Code client without a Conductor account:
//
//	go run ./tools/fakeconductor -listen 127.0.0.1:3790
//	CONDUCTOR_API_KEY=test-key CONDUCTOR_API_URL=http://127.0.0.1:3790 t3code-conductor
package main

import (
	"bytes"
	"flag"
	"image"
	"image/color"
	"image/png"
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
	// An agent that looked at a screenshot and now waits on a question.
	fake.AddWorkspace("ws-3", "proj-1", "landing-page")
	fake.AddSession("sess-4", "ws-3", "Tidy the landing page", "The landing page looks off. Take a look.")
	fake.Wake("sess-4")
	fake.ReadImage("sess-4", "/tmp/landing.png", "image/png", sampleScreenshot())
	fake.Say("sess-4", "Here's the page as it stands, see `/tmp/landing.png`, with my notes in `/tmp/notes.md`:\n\n![Landing page](/tmp/landing.png)")
	fake.Ask("sess-4", "Layout", "The hero overlaps the menu. How should I fix it?", "Shrink the hero", "Move the menu")

	log.Printf("fake Conductor on http://%s (API key: test-key)", *listen)
	log.Fatal(http.ListenAndServe(*listen, fake))
}

// sampleScreenshot is a small PNG to stand in for a screenshot.
func sampleScreenshot() []byte {
	img := image.NewRGBA(image.Rect(0, 0, 480, 270))
	for y := range 270 {
		for x := range 480 {
			img.Set(x, y, color.RGBA{R: uint8(x / 2), G: uint8(y), B: 160, A: 255})
		}
	}
	var buf bytes.Buffer
	_ = png.Encode(&buf, img)
	return buf.Bytes()
}
