/**
 * Example 8: WebSocket Single Reconnection Lock
 *
 * Demonstrates using Coalescer to ensure that when a connection drops,
 * multiple triggers / message queues don't spawn multiple reconnection handshakes.
 */

import { Coalescer } from "../src/index.js";

const coal = new Coalescer();

class SimulatedWebSocket {
  public isConnected = false;
  private connectionAttempts = 0;

  async connect(): Promise<string> {
    // If multiple calls arrive while reconnecting, dedupe wraps them into one
    return coal.dedupe("ws:connect", async () => {
      this.connectionAttempts++;
      console.log(`  --> [WebSocket] Performing TLS handshake & protocol upgrade (Attempt #${this.connectionAttempts})...`);
      await new Promise((resolve) => setTimeout(resolve, 200));
      this.isConnected = true;
      return "CONNECTED";
    });
  }

  get attempts(): number {
    return this.connectionAttempts;
  }
}

async function main() {
  const socket = new SimulatedWebSocket();

  console.log("Connection drops! 5 concurrent message handlers try to ensure the socket is connected...");

  const [status1, status2, status3, status4, status5] = await Promise.all([
    socket.connect(),
    socket.connect(),
    socket.connect(),
    socket.connect(),
    socket.connect(),
  ]);

  console.log(`Connection state: ${status1}`);
  console.log(`Actual handshake attempts: ${socket.attempts} (expected: 1)`);
}

main().catch(console.error);
