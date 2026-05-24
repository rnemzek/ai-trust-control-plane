import { useEffect, useRef, useState } from "react";
import { Terminal as XTerm } from "@xterm/xterm";
import { FitAddon } from "@xterm/addon-fit";
import { shellSocketUrl } from "../api";

type Conn = "connecting" | "open" | "closed";

export default function Terminal() {
  const hostRef = useRef<HTMLDivElement>(null);
  const [status, setStatus] = useState<Conn>("connecting");
  const [token, setToken] = useState("");
  const [epoch, setEpoch] = useState(0); // bump to reconnect

  useEffect(() => {
    if (!hostRef.current) return;

    const term = new XTerm({
      cursorBlink: true,
      fontFamily: "ui-monospace, Menlo, monospace",
      fontSize: 13,
      theme: { background: "#0b0f1a", foreground: "#e5e9f0" },
    });
    const fit = new FitAddon();
    term.loadAddon(fit);
    term.open(hostRef.current);
    fit.fit();

    const sendResize = (ws: WebSocket) => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(
          JSON.stringify({ type: "resize", cols: term.cols, rows: term.rows })
        );
      }
    };

    setStatus("connecting");
    const ws = new WebSocket(shellSocketUrl(token || undefined));

    ws.onopen = () => {
      setStatus("open");
      term.focus();
      sendResize(ws);
    };
    ws.onmessage = (ev) => term.write(ev.data as string);
    ws.onclose = () => {
      setStatus("closed");
      term.write("\r\n\x1b[90m[session closed]\x1b[0m\r\n");
    };
    ws.onerror = () => setStatus("closed");

    const dataSub = term.onData((d) => {
      if (ws.readyState === WebSocket.OPEN) ws.send(d);
    });

    const onResize = () => {
      fit.fit();
      sendResize(ws);
    };
    window.addEventListener("resize", onResize);

    return () => {
      window.removeEventListener("resize", onResize);
      dataSub.dispose();
      ws.close();
      term.dispose();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [epoch]);

  const tone =
    status === "open" ? "bg-good" : status === "closed" ? "bg-bad" : "bg-warn";

  return (
    <div className="space-y-4">
      <header className="flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold text-white">Browser Terminal</h1>
          <p className="text-sm text-slate-400">
            Constrained pty session over <code>WS /v1/admin/shell</code>.
          </p>
        </div>
        <div className="flex items-center gap-3">
          <input
            value={token}
            onChange={(e) => setToken(e.target.value)}
            placeholder="shell token (if set)"
            className="rounded-lg border border-edge bg-ink px-3 py-1.5 text-sm text-slate-200 outline-none focus:border-accent"
          />
          <button
            className="btn bg-accent/20 text-accent hover:bg-accent/30"
            onClick={() => setEpoch((n) => n + 1)}
          >
            Reconnect
          </button>
          <div className="flex items-center gap-2 text-xs text-slate-400">
            <span className={`h-2.5 w-2.5 rounded-full ${tone}`} />
            {status}
          </div>
        </div>
      </header>

      <div className="card p-2">
        <div ref={hostRef} className="h-[480px] w-full" />
      </div>
    </div>
  );
}
