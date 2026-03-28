#!/usr/bin/env node
"use strict";

const { WebSocket } = require("ws");
const { spawn, execSync } = require("child_process");
const os = require("os");
const fs = require("fs");

// ─── tmux helpers ────────────────────────────────────────────────────────────
let tmuxAvailable = null; // lazy check
function hasTmux() {
  if (tmuxAvailable === null) {
    try { execSync("which tmux", { stdio: "pipe" }); tmuxAvailable = true; }
    catch { tmuxAvailable = false; }
  }
  return tmuxAvailable;
}
function escShell(s) { return "'" + s.replace(/'/g, "'\\''") + "'"; }

const TOKEN = process.argv[2];
const SERVER = process.env.BRIDGE_SERVER || "wss://bridge.openplex.net/ws";
const RECONNECT_DELAY = 3000;
const EXEC_TIMEOUT_MS = parseInt(process.env.EXEC_TIMEOUT || "300000"); // 5 min
const PTY_TIMEOUT_MS = parseInt(process.env.PTY_TIMEOUT || "600000"); // 10 min
const DETACH_KEY = 0x1d; // Ctrl+]

if (!TOKEN) {
  console.error("Usage: npx -y @caochitam/ai-support <TOKEN>");
  console.error("       BRIDGE_SERVER=wss://... npx -y @caochitam/ai-support <TOKEN>");
  process.exit(1);
}

let reconnectTimer = null;
let currentWs = null;
let stopping = false;
let consecutiveFailures = 0;
let previouslyConnected = false;
const MAX_RECONNECT_FAILURES = 5;

// ─── PTY State ──────────────────────────────────────────────────────────────
// ptyId -> { process, command, attached, killTimer, pendingOutput: string[], pendingExitCode: number|null }
const activePtys = new Map();
let attachedPtyId = null;     // currently attached PTY (user sees output, can type)
let stdinRawBefore = false;   // was stdin in raw mode before attach?
let stdinHandler = null;      // current stdin data handler

// ─── Graceful shutdown ──────────────────────────────────────────────────────
function gracefulShutdown() {
  stopping = true;
  detachPty();
  for (const [id, pty] of activePtys) {
    if (pty.useTmux) {
      if (pty.pollTimer) clearInterval(pty.pollTimer);
      try { execSync("tmux kill-session -t " + pty.tmuxSession, { stdio: "pipe" }); } catch {}
    } else {
      try { pty.process.kill("SIGTERM"); } catch {}
    }
    if (pty.killTimer) clearTimeout(pty.killTimer);
  }
  activePtys.clear();
  console.log("\n[bridge] Disconnecting...");
  if (reconnectTimer) clearTimeout(reconnectTimer);
  if (currentWs) { try { currentWs.close(); } catch {} }
  process.exit(0);
}

// Handle Ctrl+C: if attached to PTY, send to PTY; otherwise shutdown
let ctrlCCount = 0;
let ctrlCTimer = null;
process.on("SIGINT", () => {
  if (attachedPtyId) {
    const pty = activePtys.get(attachedPtyId);
    if (pty && pty.process && !pty.process.killed) {
      try { pty.process.stdin.write("\x03"); } catch {}
      // Double Ctrl+C within 1s = force detach
      ctrlCCount++;
      if (ctrlCCount >= 2) {
        ctrlCCount = 0;
        if (ctrlCTimer) clearTimeout(ctrlCTimer);
        console.log("\n[pty] Force detach (double Ctrl+C)");
        detachPty();
        return;
      }
      if (ctrlCTimer) clearTimeout(ctrlCTimer);
      ctrlCTimer = setTimeout(() => { ctrlCCount = 0; }, 1000);
      return;
    }
  }
  gracefulShutdown();
});

// ─── PTY: Attach/Detach terminal ────────────────────────────────────────────
function attachPty(ptyId) {
  if (attachedPtyId === ptyId) return;
  if (attachedPtyId) detachPty();

  const pty = activePtys.get(ptyId);
  if (!pty) return;

  attachedPtyId = ptyId;
  pty.attached = true;

  const cmdShort = pty.command.length > 50 ? pty.command.slice(0, 47) + "..." : pty.command;
  console.log("");
  console.log("[pty] ══════════════════════════════════════════════════");
  console.log("[pty] \u25b6 Shared terminal: " + cmdShort);
  console.log("[pty]   Both you and bot can type input.");
  console.log("[pty]   Ctrl+] = detach | Double Ctrl+C = force detach");
  console.log("[pty] ══════════════════════════════════════════════════");
  console.log("");

  if (process.stdin.isTTY) {
    stdinRawBefore = process.stdin.isRaw || false;
    process.stdin.setRawMode(true);
    process.stdin.resume();
    stdinHandler = onStdinData;
    process.stdin.on("data", stdinHandler);
  }
}

function detachPty() {
  if (!attachedPtyId) return;
  const pty = activePtys.get(attachedPtyId);
  if (pty) pty.attached = false;

  if (process.stdin.isTTY && stdinHandler) {
    process.stdin.removeListener("data", stdinHandler);
    stdinHandler = null;
    try { process.stdin.setRawMode(stdinRawBefore); } catch {}
    if (!stdinRawBefore) process.stdin.pause();
  }

  console.log("");
  console.log("[pty] ══════════════════════════════════════════════════");
  console.log("[pty] \u25a0 Detached. Process still running in background.");
  console.log("[pty]   Bot can still interact with it.");
  console.log("[pty] ══════════════════════════════════════════════════");
  console.log("");
  attachedPtyId = null;
}

function onStdinData(chunk) {
  if (!attachedPtyId) return;
  const pty = activePtys.get(attachedPtyId);
  if (!pty || pty.process.killed) return;

  // Check for detach key (Ctrl+])
  for (let i = 0; i < chunk.length; i++) {
    if (chunk[i] === DETACH_KEY) {
      detachPty();
      return;
    }
  }

  // Forward user input to PTY process stdin
  try {
    pty.process.stdin.write(chunk);
    // Notify server so bot can see what user typed
    safeSend(currentWs, { type: "pty-user-input", ptyId: attachedPtyId, data: chunk.toString() });
  } catch {}
}

// ─── PTY: Handle messages from server ───────────────────────────────────────
function handlePtyStart(ws, ptyId, command, cols, rows) {
  console.log("\n[bridge] Starting interactive: " + command);

  const useTmux = hasTmux() && os.platform() !== "win32";

  if (useTmux) {
    // ── tmux mode: real PTY, user can attach directly ──
    const sessionName = "ai_" + ptyId.slice(0, 8);
    try {
      execSync("tmux new-session -d -s " + sessionName + " -x " + (cols || 120) + " -y " + (rows || 30) + " " + escShell(command), { stdio: "pipe" });
    } catch (err) {
      safeSend(ws, { type: "pty-error", ptyId, error: "tmux start failed: " + err.message });
      safeSend(ws, { type: "pty-exit", ptyId, exitCode: -1 });
      return;
    }

    let lastOutput = "";
    const pty = { ptyId, command, useTmux: true, tmuxSession: sessionName, attached: false, pollTimer: null, killTimer: null, pendingOutput: [], pendingExitCode: null };
    activePtys.set(ptyId, pty);

    safeSend(ws, { type: "pty-started", ptyId, tmuxSession: sessionName });

    // Polling loop: capture tmux pane content every 1s
    pty.pollTimer = setInterval(() => {
      try {
        // Check if session still alive
        try { execSync("tmux has-session -t " + sessionName + " 2>/dev/null", { stdio: "pipe" }); }
        catch {
          // Session ended
          clearInterval(pty.pollTimer);
          console.log("[pty] tmux session ended");
          activePtys.delete(ptyId);
          safeSend(currentWs, { type: "pty-exit", ptyId, exitCode: 0 });
          return;
        }
        // Capture pane content
        const output = execSync("tmux capture-pane -t " + sessionName + " -p 2>/dev/null", { encoding: "utf-8", maxBuffer: 1024 * 1024 });
        if (output !== lastOutput) {
          const data = output; // Send full snapshot — server can diff if needed
          lastOutput = output;
          if (currentWs && currentWs.readyState === WebSocket.OPEN) {
            safeSend(currentWs, { type: "pty-output", ptyId, data });
          } else {
            pty.pendingOutput.push(data);
          }
        }
      } catch {}
    }, 1000);

    // Timeout
    pty.killTimer = setTimeout(() => {
      console.log("\n[pty] Timeout (" + (PTY_TIMEOUT_MS / 1000) + "s) - killing tmux session");
      try { execSync("tmux kill-session -t " + sessionName, { stdio: "pipe" }); } catch {}
    }, PTY_TIMEOUT_MS);

    // User instructions
    console.log("");
    console.log("[pty] ══════════════════════════════════════════════════");
    console.log("[pty] Interactive command started in tmux: " + sessionName);
    console.log("[pty] To interact DIRECTLY, run in another terminal:");
    console.log("[pty]   tmux attach -t " + sessionName);
    console.log("[pty] Bot is monitoring output and can intervene.");
    console.log("[pty] ══════════════════════════════════════════════════");
    console.log("");

  } else {
    // ── Legacy mode: spawn with pipes (no real PTY) ──
    const isWin = os.platform() === "win32";
    const shell = isWin ? "cmd.exe" : "sh";
    const shellArgs = isWin ? ["/c", command] : ["-c", command];

    const child = spawn(shell, shellArgs, {
      stdio: ["pipe", "pipe", "pipe"],
      env: { ...process.env, COLUMNS: String(cols || 120), LINES: String(rows || 30), TERM: process.env.TERM || "xterm-256color" },
    });

    const killTimer = setTimeout(() => {
      console.log("\n[pty] Timeout (" + (PTY_TIMEOUT_MS / 1000) + "s) - killing process");
      try { child.kill("SIGTERM"); } catch {}
      setTimeout(() => { try { child.kill("SIGKILL"); } catch {} }, 2000);
    }, PTY_TIMEOUT_MS);

    const pty = { process: child, ptyId, command, useTmux: false, attached: false, killTimer, pendingOutput: [], pendingExitCode: null };
    activePtys.set(ptyId, pty);

    safeSend(ws, { type: "pty-started", ptyId });

    child.stdout.on("data", (chunk) => {
      const text = chunk.toString();
      if (currentWs && currentWs.readyState === WebSocket.OPEN) { safeSend(currentWs, { type: "pty-output", ptyId, data: text }); }
      else { pty.pendingOutput.push(text); }
      if (attachedPtyId === ptyId) process.stdout.write(text);
    });
    child.stderr.on("data", (chunk) => {
      const text = chunk.toString();
      if (currentWs && currentWs.readyState === WebSocket.OPEN) { safeSend(currentWs, { type: "pty-output", ptyId, data: text }); }
      else { pty.pendingOutput.push(text); }
      if (attachedPtyId === ptyId) process.stderr.write(text);
    });
    child.on("close", (exitCode) => {
      clearTimeout(killTimer);
      const code = exitCode != null ? exitCode : -1;
      if (attachedPtyId === ptyId) detachPty();
      console.log("[pty] Process exited (code " + code + ")");
      if (currentWs && currentWs.readyState === WebSocket.OPEN) { activePtys.delete(ptyId); safeSend(currentWs, { type: "pty-exit", ptyId, exitCode: code }); }
      else { pty.pendingExitCode = code; }
    });
    child.on("error", (err) => {
      clearTimeout(killTimer);
      if (attachedPtyId === ptyId) detachPty();
      console.log("[pty] Process error: " + err.message);
      if (currentWs && currentWs.readyState === WebSocket.OPEN) { activePtys.delete(ptyId); safeSend(currentWs, { type: "pty-error", ptyId, error: err.message }); safeSend(currentWs, { type: "pty-exit", ptyId, exitCode: -1 }); }
      else { pty.pendingOutput.push("\n[PTY Error: " + err.message + "]"); pty.pendingExitCode = -1; }
    });
    attachPty(ptyId);
  }
}

function handlePtyInput(ptyId, data) {
  const pty = activePtys.get(ptyId);
  if (!pty) return;

  if (pty.useTmux) {
    // ── tmux mode: use tmux send-keys ──
    const session = pty.tmuxSession;
    // Map escape sequences to tmux key names
    const keyMap = [
      ["\r", "Enter"], ["\n", "Enter"],
      ["\x03", "C-c"], ["\x09", "Tab"],
      ["\x1b[A", "Up"], ["\x1b[B", "Down"],
      ["\x1b[C", "Right"], ["\x1b[D", "Left"],
      ["\x1b", "Escape"],
    ];
    let remaining = data;
    for (const [seq, key] of keyMap) {
      while (remaining.includes(seq)) {
        const idx = remaining.indexOf(seq);
        // Send literal text before the key
        const before = remaining.slice(0, idx);
        if (before) { try { execSync("tmux send-keys -t " + session + " -l " + escShell(before), { stdio: "pipe" }); } catch {} }
        // Send the special key
        try { execSync("tmux send-keys -t " + session + " " + key, { stdio: "pipe" }); } catch {}
        remaining = remaining.slice(idx + seq.length);
      }
    }
    // Send any remaining literal text
    if (remaining) {
      try { execSync("tmux send-keys -t " + session + " -l " + escShell(remaining), { stdio: "pipe" }); } catch {}
    }
  } else {
    // ── Legacy mode ──
    if (!pty.process || pty.process.killed) return;
    if (attachedPtyId === ptyId) {
      const display = data.replace(/[\r\n]+$/, "");
      if (display && display !== "\r" && display !== "\n") {
        process.stdout.write("\x1b[2m[bot\u2192] " + display + "\x1b[0m\n");
      }
    }
    try { pty.process.stdin.write(data); } catch {}
  }
}

function handlePtyKill(ptyId) {
  const pty = activePtys.get(ptyId);
  if (!pty) return;

  if (attachedPtyId === ptyId) detachPty();
  if (pty.killTimer) clearTimeout(pty.killTimer);

  if (pty.useTmux) {
    if (pty.pollTimer) clearInterval(pty.pollTimer);
    try { execSync("tmux kill-session -t " + pty.tmuxSession, { stdio: "pipe" }); } catch {}
  } else {
    try { pty.process.kill("SIGTERM"); } catch {}
    setTimeout(() => { try { pty.process.kill("SIGKILL"); } catch {} }, 2000);
  }
  activePtys.delete(ptyId);

  console.log("[pty] Killed by bot");
}

function handlePtyResize(ptyId, cols, rows) {
  const pty = activePtys.get(ptyId);
  if (!pty) return;
  if (pty.useTmux && pty.tmuxSession) {
    try { execSync("tmux resize-window -t " + pty.tmuxSession + " -x " + (cols || 120) + " -y " + (rows || 30), { stdio: "pipe" }); } catch {}
  }
}

// ─── Connection ─────────────────────────────────────────────────────────────
function connect() {
  if (stopping) return;

  const url = SERVER + "?token=" + TOKEN;
  console.log("[bridge] Connecting to " + new URL(SERVER).hostname + "...");

  const ws = new WebSocket(url);
  currentWs = ws;

  ws.on("open", () => {
    const isReconnect = previouslyConnected;
    consecutiveFailures = 0; // Reset on successful connection
    previouslyConnected = true;

    if (isReconnect) {
      console.log("[bridge] \u2713 Reconnected!");
    } else {
      console.log("[bridge] \u2713 Connected! Waiting for commands from bot...");
      console.log("[bridge]   Machine: " + os.userInfo().username + "@" + os.hostname() + " (" + os.platform() + ")");
      console.log("[bridge]   Shared PTY: enabled");
      console.log("[bridge]   Press Ctrl+C to disconnect.\n");
    }

    ws.send(JSON.stringify({
      type: "connected",
      platform: os.platform(),
      hostname: os.hostname(),
      username: os.userInfo().username,
      capabilities: ["exec", "pty", "file-transfer"].concat(hasTmux() ? ["tmux"] : []),
      isReconnect,
      activePtyIds: Array.from(activePtys.keys()),
    }));

    // Flush buffered PTY output accumulated during disconnect
    if (isReconnect && activePtys.size > 0) {
      for (const [ptyId, pty] of activePtys) {
        // Flush buffered output
        if (pty.pendingOutput.length > 0) {
          const buffered = pty.pendingOutput.join("");
          pty.pendingOutput = [];
          safeSend(ws, { type: "pty-output", ptyId, data: buffered });
          console.log("[bridge] Flushed " + buffered.length + " chars of buffered output for PTY " + ptyId.slice(0, 8));
        }
        // Flush buffered exit
        if (pty.pendingExitCode !== null) {
          safeSend(ws, { type: "pty-exit", ptyId, exitCode: pty.pendingExitCode });
          activePtys.delete(ptyId);
          console.log("[bridge] Flushed exit (code " + pty.pendingExitCode + ") for PTY " + ptyId.slice(0, 8));
        }
      }
    }
  });

  ws.on("message", (data, isBinary) => {
    // Binary frames (file transfer) — only treat as binary if explicitly flagged
    if (isBinary && Buffer.isBuffer(data) && data.length > 37) {
      handleBinaryFrame(ws, data);
      return;
    }

    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }

    switch (msg.type) {
      case "exec":
        handleExec(ws, msg.cmdId, msg.command);
        break;
      case "pty-start":
        handlePtyStart(ws, msg.ptyId, msg.command, msg.cols, msg.rows);
        break;
      case "pty-input":
        handlePtyInput(msg.ptyId, msg.data);
        break;
      case "pty-kill":
        handlePtyKill(msg.ptyId);
        break;
      case "pty-resize":
        handlePtyResize(msg.ptyId, msg.cols, msg.rows);
        break;
      case "ping":
        ws.send(JSON.stringify({ type: "pong" }));
        break;
      case "close":
        console.log("[bridge] Session closed by server: " + (msg.reason || "unknown"));
        detachPty();
        stopping = true;
        ws.close();
        process.exit(0);
        break;
    }
  });

  ws.on("close", (code) => {
    currentWs = null;
    // Don't detach PTY — user can still see local output, will resume on reconnect
    if (stopping) return;
    if (code === 1008 || code === 4001) {
      console.error("[bridge] Session closed (code " + code + "). Token is invalid or session expired.");
      process.exit(0);
    }
    // Track consecutive failures (no successful open between closes)
    consecutiveFailures++;
    if (consecutiveFailures >= MAX_RECONNECT_FAILURES) {
      console.error("[bridge] Failed to reconnect " + consecutiveFailures + " times. Session may no longer exist.");
      console.error("[bridge] Ask the bot for a new session token.");
      process.exit(1);
    }
    console.log("[bridge] Disconnected (" + code + "). Reconnecting in " + (RECONNECT_DELAY / 1000) + "s... (attempt " + consecutiveFailures + "/" + MAX_RECONNECT_FAILURES + ")");
    reconnectTimer = setTimeout(connect, RECONNECT_DELAY);
  });

  ws.on("error", (err) => {
    if (err.code === "ECONNREFUSED") {
      console.error("[bridge] Cannot connect to " + SERVER);
    }
    // HTTP upgrade rejection (401/410) means token/session is invalid
    if (err.message && (err.message.includes("401") || err.message.includes("410"))) {
      console.error("[bridge] Server rejected connection — token invalid or session expired.");
      stopping = true;
      process.exit(1);
    }
  });
}

// ─── Exec (non-interactive) ─────────────────────────────────────────────────
function handleExec(ws, cmdId, command) {
  console.log("\n[bridge] \u25ba " + command);

  const isWin = os.platform() === "win32";
  const shell = isWin ? "cmd.exe" : "sh";
  const shellArgs = isWin ? ["/c", command] : ["-c", command];
  const child = spawn(shell, shellArgs, {
    stdio: ["ignore", "pipe", "pipe"],
  });

  let killed = false;
  const killTimer = setTimeout(() => {
    killed = true;
    try { child.kill("SIGTERM"); } catch {}
    setTimeout(() => { try { child.kill("SIGKILL"); } catch {} }, 2000);
  }, EXEC_TIMEOUT_MS);

  child.stdout.on("data", (chunk) => {
    const text = chunk.toString();
    process.stdout.write(text);
    safeSend(currentWs, { type: "output", cmdId, stream: "stdout", chunk: text });
  });

  child.stderr.on("data", (chunk) => {
    const text = chunk.toString();
    process.stderr.write(text);
    safeSend(currentWs, { type: "output", cmdId, stream: "stderr", chunk: text });
  });

  child.on("close", (exitCode) => {
    clearTimeout(killTimer);
    console.log("[bridge] \u2713 exit " + exitCode);
    safeSend(currentWs, { type: "done", cmdId, exitCode: exitCode != null ? exitCode : -1, timedOut: killed });
  });

  child.on("error", (err) => {
    clearTimeout(killTimer);
    safeSend(currentWs, { type: "output", cmdId, stream: "stderr", chunk: "spawn error: " + err.message + "\n" });
    safeSend(currentWs, { type: "done", cmdId, exitCode: -1, timedOut: false });
  });
}

// ─── Binary frame handler (file transfer) ───────────────────────────────────
function handleBinaryFrame(ws, data) {
  if (data.length < 37) return;
  const frameType = data[0];
  const fileId = data.slice(1, 37).toString("utf8");
  const payload = data.slice(37);

  // Type 2 = download request: read file and send back
  if (frameType === 2) {
    const filePath = payload.toString("utf8");
    try {
      const content = fs.readFileSync(filePath);
      const header = Buffer.alloc(37);
      header[0] = 3; // Type 3 = download response
      header.write(fileId, 1, 36, "utf8");
      ws.send(Buffer.concat([header, content]));
    } catch (err) {
      safeSend(ws, { type: "file-error", fileId, error: err.message });
    }
  }
}

// ─── Utils ──────────────────────────────────────────────────────────────────
function safeSend(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(data)); } catch {}
  }
}

connect();
