package main

import (
        "encoding/json"
        "fmt"
        "log"
        "net/http"
        "sync"

        "github.com/gorilla/websocket"
)

type Message struct {
        ID       string `json:"id"`
        Content  string `json:"content"`
        SelStart int    `json:"selStart"`
        SelEnd   int    `json:"selEnd"`
}

var upgrader = websocket.Upgrader{
        CheckOrigin: func(r *http.Request) bool { return true },
}

var clients = make(map[*websocket.Conn]bool)
var clientsMutex = sync.Mutex{}
var lastMsg []byte
var lastMsgMutex = sync.Mutex{}

func init() {
        // initial empty message
        m := Message{ID: "server", Content: "", SelStart: 0, SelEnd: 0}
        b, _ := json.Marshal(m)
        lastMsg = b
}

func handleHome(w http.ResponseWriter, r *http.Request) {
        html := `
<!DOCTYPE html>
<html lang="id">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Realtime Editor (app3)</title>
<style>
html,body{height:100%;margin:0;padding:0}
textarea#editor{
  width:100vw;
  height:100vh;
  box-sizing:border-box;
  padding:12px;
  font-family:ui-monospace, SFMono-Regular, Menlo, Monaco, "Roboto Mono", "Courier New", monospace;
  font-size:18px;
  line-height:1.4;
  resize:none;
  border:none;
  outline:none;
}
.small-note {
  position:fixed;
  right:8px;
  bottom:8px;
  background:#00000066;
  color:#fff;
  padding:6px 8px;
  font-size:12px;
  border-radius:6px;
}
</style>
</head>
<body>
<textarea id="editor" placeholder="Mulai ketik..."></textarea>
<div class="small-note">Ctrl/Cmd+S = simpan lokal (tidak otomatis)</div>
<script>
const editor = document.getElementById("editor");
const uid = "u" + Math.floor(Math.random()*1e9) + "_" + Date.now();
const ws = new WebSocket("ws://"+location.host+"/ws");

// throttle send (send at most once per 120ms)
let sendTimer = null;
function sendState(){
  const msg = {
    id: uid,
    content: editor.value,
    selStart: editor.selectionStart,
    selEnd: editor.selectionEnd
  };
  ws.send(JSON.stringify(msg));
}

editor.addEventListener("input", () => {
  if(sendTimer) clearTimeout(sendTimer);
  sendTimer = setTimeout(sendState, 120);
});

// also send cursor moves (so others can better sync) - debounce short
let cursorTimer = null;
editor.addEventListener("keyup", () => {
  if(cursorTimer) clearTimeout(cursorTimer);
  cursorTimer = setTimeout(() => {
    const msg = { id: uid, content: editor.value, selStart: editor.selectionStart, selEnd: editor.selectionEnd };
    ws.send(JSON.stringify(msg));
  }, 180);
});

// receive updates
ws.onmessage = (evt) => {
  try {
    const m = JSON.parse(evt.data);
    if(!m || typeof m !== "object") return;
    if(m.id === uid) return; // ignore our own echo
    // preserve our cursor relative position if needed:
    const ourStart = editor.selectionStart;
    const ourEnd = editor.selectionEnd;

    // apply remote content and attempt to keep our cursor roughly same logical position:
    const prev = editor.value;
    editor.value = m.content;

    // if our previous selection still valid, keep it; otherwise clamp.
    let newStart = Math.min(ourStart, editor.value.length);
    let newEnd = Math.min(ourEnd, editor.value.length);

    // If remote provided selection, but we want to keep our local cursor, prefer local.
    // However if remote was typed recently and we have no selection, try to place cursor near remote sel.
    if((ourStart === ourEnd) && (typeof m.selStart === "number")) {
      // if remote sel is near end, keep it; otherwise keep our cursor
      if(Math.abs(m.selStart - newStart) < 50) {
        newStart = Math.min(m.selStart, editor.value.length);
        newEnd = Math.min(m.selEnd, editor.value.length);
      }
    }

    editor.selectionStart = newStart;
    editor.selectionEnd = newEnd;
  } catch (e) {
    // ignore malformed
  }
};

// send initial handshake after open to request latest content (server will already send lastMsg)
ws.onopen = () => {
  // small ping: ask server to resend last state (server already sends on connect)
  // but we can still do a quick local send to inform others we joined (optional)
  console.log("ws open, uid=", uid);
};

// optional: save local on Ctrl+S to file via blob (client-side)
window.addEventListener("keydown", (e) => {
  if((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "s") {
    e.preventDefault();
    const blob = new Blob([editor.value], {type: "text/plain;charset=utf-8"});
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = "notes.txt";
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }
});
</script>
</body>
</html>
`
        w.Header().Set("Content-Type", "text/html")
        w.Write([]byte(html))
}

func handleWS(w http.ResponseWriter, r *http.Request) {
        conn, err := upgrader.Upgrade(w, r, nil)
        if err != nil {
                log.Println("Upgrade error:", err)
                return
        }
        // ensure conn closed on return
        defer conn.Close()

        clientsMutex.Lock()
        clients[conn] = true
        clientsMutex.Unlock()

        // send last message (latest state) to new client
        lastMsgMutex.Lock()
        if lastMsg != nil {
                conn.WriteMessage(websocket.TextMessage, lastMsg)
        }
        lastMsgMutex.Unlock()

        for {
                _, msg, err := conn.ReadMessage()
                if err != nil {
                        // client disconnected
                        break
                }
                // store as last message and broadcast
                lastMsgMutex.Lock()
                lastMsg = make([]byte, len(msg))
                copy(lastMsg, msg)
                lastMsgMutex.Unlock()

                broadcast(msg)
        }

        clientsMutex.Lock()
        delete(clients, conn)
        clientsMutex.Unlock()
}

func broadcast(msg []byte) {
        clientsMutex.Lock()
        defer clientsMutex.Unlock()
        for conn := range clients {
                // write in goroutine if you expect slow clients (simple approach: write directly)
                if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
                        conn.Close()
                        delete(clients, conn)
                }
        }
}

func main() {
        http.HandleFunc("/", handleHome)
        http.HandleFunc("/ws", handleWS)
        fmt.Println("Server running at :8080")
        log.Fatal(http.ListenAndServe(":8080", nil))
}
